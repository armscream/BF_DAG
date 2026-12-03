// BF_DAG-private types. The cross-ABI scheduler types live in Core/scheduler.odin.
package BF_DAG

import "../../Core"
import simd "core:simd"

// systems is borrowed; dependencies is owned by BF_DAG and freed after
// compile_frame_dag returns.
System_Registry :: struct {
	systems:      []Core.System_Entry,
	dependencies: [dynamic]Core.System_Dependency,
}

// CPU_ISA is the widest portable instruction set the scheduler detected at
// init. A single build reports what the host actually supports so systems can
// pick a matching code path without a per-microarchitecture binary.
CPU_ISA :: enum u8 {
	Baseline,
	SSE2,
	AVX2,
	AVX512,
	NEON,
}

MAX_NUMA_NODES :: 32

// CPU_Node describes one logical processor as reported by the OS topology.
CPU_Node :: struct {
	logical_index:    int, // OS logical processor / CPU-set id
	processor_index:  int, // index within the processor group (affinity fallback)
	group:            int, // Windows processor group; 0 elsewhere
	core:             int, // physical core id within the package
	numa_node:        int,
	efficiency_class: int, // Windows: higher = faster performance core, min = efficiency core; 0 elsewhere
	cpu_set_id:       u32, // Windows CPU set id; equals logical_index elsewhere
}

CPU_Info :: struct {
	logical_cores:     int,
	physical_cores:    int,
	numa_nodes:        int,
	performance_cores: int,
	efficiency_cores:  int,
	has_smt:           bool,
	has_hybrid:        bool,
	isa:               CPU_ISA,
	has_sse2:          bool,
	has_avx2:          bool,
	has_avx512:        bool,
	has_fma:           bool,
	has_neon:          bool,
	name:              string,
	nodes:             []CPU_Node,
}

// A compiled-DAG node's entry point. It receives a
// ^Core.Scheduler_System_Context cast to rawptr; see run_claimed_node in
// scheduler.odin. Barrier nodes have a nil entry in Frame_DAG.task_fns.
Task_Proc :: proc(ctx: rawptr)

// Task is cold per-node metadata: only compile_frame_dag and the name lookup
// touch it. The execution pointer lives in Frame_DAG.task_fns so the hot
// run_claimed_node path streams one pointer array instead of pulling the whole
// descriptor into cache.
Task :: struct {
	id:         Core.System_ID,
	name:       string,
	read_mask:  Core.Access_Mask,
	write_mask: Core.Access_Mask,
}

// Access masks are four u64 words. On every target with usable SIMD this maps
// to one SSE2/NEON (or wider) AND, halving the work of the scalar loop the
// compiler would otherwise leave at -o:speed.
mask_intersects :: #force_inline proc(a, b: Core.Access_Mask) -> bool {
	when ODIN_ARCH == .amd64 || ODIN_ARCH == .arm64 {
		av := simd.from_array(a.words)
		bv := simd.from_array(b.words)
		intersection := av & bv
		return simd.extract(intersection, 0) != 0 ||
		       simd.extract(intersection, 1) != 0 ||
		       simd.extract(intersection, 2) != 0 ||
		       simd.extract(intersection, 3) != 0
	} else {
		return Core.access_mask_intersects(a, b)
	}
}

task_conflict :: proc(a, b: ^Task) -> bool {
	if a == nil || b == nil do return false
	if mask_intersects(a.write_mask, b.write_mask) do return true
	if mask_intersects(a.write_mask, b.read_mask) do return true
	return mask_intersects(a.read_mask, b.write_mask)
}
