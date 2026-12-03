#+build linux
// Engine/src/Modules/BF_DAG/cpu_linux.odin
package BF_DAG

import "core:c"
import "core:mem"
import "core:sys/info"

foreign import libc "system:libc.so.6"

foreign libc {
	sched_getaffinity :: proc(pid: c.int, cpusetsize: c.size_t, mask: rawptr) -> c.int ---
	sched_setaffinity :: proc(pid: c.int, cpusetsize: c.size_t, mask: rawptr) -> c.int ---
}

CPU_SET_WORDS :: 16
CPU_SET_BYTES :: CPU_SET_WORDS * size_of(u64)

// Linux exposes full topology through sysfs, but it is not uniformly present
// in containers. Fall back to the core count and model SMT siblings by
// wrapping logical indices over the physical core count.
cpu_platform_topology :: proc(allocator: mem.Allocator) -> ([]CPU_Node, int) {
	physical, logical, ok := info.cpu_core_count()
	if !ok || logical <= 0 {
		logical = 4
		physical = 4
	}
	if physical <= 0 do physical = logical

	nodes := make([]CPU_Node, logical, allocator)
	for i in 0 ..< logical {
		nodes[i] = CPU_Node {
			logical_index    = i,
			processor_index  = i,
			group            = 0,
			core             = i % physical,
			numa_node        = 0,
			efficiency_class = 0,
			cpu_set_id       = u32(i),
		}
	}
	return nodes, 1
}

cpu_platform_pin_current_thread :: proc(node: CPU_Node) -> bool {
	if node.logical_index < 0 || node.logical_index >= CPU_SET_WORDS * 64 do return false

	allowed: [CPU_SET_WORDS]u64
	if sched_getaffinity(0, CPU_SET_BYTES, &allowed) != 0 do return false

	word := node.logical_index / 64
	bit := uint(node.logical_index % 64)
	// Respect cgroup / container masks instead of assuming every CPU exists.
	if allowed[word] & (u64(1) << bit) == 0 do return false

	mask: [CPU_SET_WORDS]u64
	mask[word] = u64(1) << bit
	return sched_setaffinity(0, CPU_SET_BYTES, &mask) == 0
}
