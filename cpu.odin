// Engine/src/Modules/BF_DAG/cpu.odin
//
// Runtime CPU detection. BF_DAG ships one build for every host: the worker
// count, affinity plan and SIMD capability are derived here during module
// registration instead of baking -microarch:native into the binary.
//
// Platform hooks live in cpu_windows.odin / cpu_linux.odin / cpu_other.odin.
package BF_DAG

import "core:mem"
import "core:slice"
import "core:sys/info"

// detect_cpu_info fills CPU_Info from the OS. `nodes` is owned by the caller
// (the scheduler runtime frees it with the same allocator).
detect_cpu_info :: proc(allocator: mem.Allocator = context.allocator) -> CPU_Info {
	physical, logical, ok := info.cpu_core_count()
	if !ok || logical <= 0 {
		logical = 4
		physical = 4
	}
	if physical <= 0 do physical = logical

	cpu := CPU_Info {
		logical_cores  = logical,
		physical_cores = physical,
		numa_nodes     = 1,
		name           = info.cpu_name(),
	}

	features := info.cpu_features()
	when ODIN_ARCH == .amd64 || ODIN_ARCH == .i386 {
		cpu.has_sse2 = .sse2 in features
		cpu.has_avx2 = .avx2 in features
		cpu.has_avx512 = .avx512f in features
		cpu.has_fma = .fma in features

		cpu.isa = .Baseline
		if cpu.has_sse2 do cpu.isa = .SSE2
		if cpu.has_avx2 do cpu.isa = .AVX2
		if cpu.has_avx512 do cpu.isa = .AVX512
	} else when ODIN_ARCH == .arm64 || ODIN_ARCH == .arm32 {
		cpu.has_neon = .asimd in features
		cpu.isa = .Baseline
		if cpu.has_neon do cpu.isa = .NEON
	}

	nodes, numa_count := cpu_platform_topology(allocator)
	if len(nodes) > 0 {
		cpu.nodes = nodes
		cpu.logical_cores = len(nodes)
		if numa_count > 0 do cpu.numa_nodes = numa_count

		// One logical processor per physical core.
		seen: map[u64]bool
		seen = make(map[u64]bool, len(nodes), allocator)
		defer delete(seen)

		// Two passes: the first establishes the class range, the second counts
		// cores. Classifying while discovering eff_max would mislabel the cores
		// visited before the maximum.
		eff_min := 255
		eff_max := 0
		for node in nodes {
			eff_min = min(eff_min, node.efficiency_class)
			eff_max = max(eff_max, node.efficiency_class)
		}

		// Windows defines a higher EfficiencyClass as faster (performance core)
		// and the minimum as the efficiency core, so performance cores are eff_max.
		perf_cores := 0
		eff_cores := 0
		for node in nodes {
			key := u64(u32(node.group)) << 32 | u64(u32(node.core))
			if key in seen do continue
			seen[key] = true
			if node.efficiency_class == eff_max {
				perf_cores += 1
			} else {
				eff_cores += 1
			}
		}

		if len(seen) > 0 {
			cpu.physical_cores = len(seen)
			cpu.has_smt = len(nodes) > cpu.physical_cores
		}
		cpu.has_hybrid = eff_min != eff_max
		if cpu.has_hybrid {
			cpu.performance_cores = perf_cores
			cpu.efficiency_cores = eff_cores
		} else {
			cpu.performance_cores = cpu.physical_cores
			cpu.efficiency_cores = 0
		}
	}

	return cpu
}

// cpu_plan_workers returns logical processor ids for `count` worker threads.
// It picks one logical processor per physical core, prefers the performance
// class on hybrid CPUs, and round-robins across NUMA nodes so workers do not
// all migrate onto the same socket.
cpu_plan_workers :: proc(cpu: ^CPU_Info, count: int, allocator: mem.Allocator) -> []int {
	if count <= 0 || cpu == nil || len(cpu.nodes) == 0 do return nil

	cores: [dynamic]CPU_Node
	cores = make([dynamic]CPU_Node, 0, len(cpu.nodes), allocator)
	defer delete(cores)

	seen: map[u64]bool
	seen = make(map[u64]bool, len(cpu.nodes), allocator)
	defer delete(seen)

	for node in cpu.nodes {
		key := u64(u32(node.group)) << 32 | u64(u32(node.core))
		if key in seen do continue
		seen[key] = true
		append(&cores, node)
	}

	// If more workers than physical cores are requested, add SMT siblings.
	if count > len(cores) {
		for node in cpu.nodes {
			already := false
			for core in cores {
				if core.group == node.group && core.core == node.core {
					already = true
					break
				}
			}
			if !already do append(&cores, node)
		}
	}
	if len(cores) == 0 do return nil

	// Higher efficiency_class is the faster core on Windows hybrid parts, so
	// sort descending to place performance cores first.
	slice.sort_by(cores[:], proc(a, b: CPU_Node) -> bool {
		if a.efficiency_class != b.efficiency_class do return a.efficiency_class > b.efficiency_class
		if a.logical_index != b.logical_index do return a.logical_index < b.logical_index
		return a.group < b.group
	})

	numa_count := clamp(cpu.numa_nodes, 1, MAX_NUMA_NODES)
	per_node: [MAX_NUMA_NODES][dynamic]CPU_Node
	for i in 0 ..< MAX_NUMA_NODES do per_node[i] = make([dynamic]CPU_Node, 0, 8, allocator)
	defer {
		for i in 0 ..< MAX_NUMA_NODES do delete(per_node[i])
	}

	for core in cores {
		ni := clamp(core.numa_node, 0, numa_count - 1)
		append(&per_node[ni], core)
	}

	result := make([]int, count, allocator)
	for i in 0 ..< count do result[i] = -1
	cursors: [MAX_NUMA_NODES]int
	for i in 0 ..< count {
		picked := -1
		for attempt in 0 ..< numa_count {
			ni := (i + attempt) % numa_count
			if cursors[ni] >= len(per_node[ni]) do continue
			picked = per_node[ni][cursors[ni]].logical_index
			cursors[ni] += 1
			break
		}
		// Extras beyond the logical CPU count stay unpinned rather than
		// stacking two workers on one core.
		result[i] = picked
	}
	return result
}

cpu_find_node :: proc(cpu: ^CPU_Info, logical_index: int) -> (CPU_Node, bool) {
	if cpu == nil do return {}, false
	for node in cpu.nodes {
		if node.logical_index == logical_index do return node, true
	}
	return {}, false
}
