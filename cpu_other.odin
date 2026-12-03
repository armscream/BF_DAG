#+build darwin, freebsd, openbsd, netbsd
// Engine/src/Modules/BF_DAG/cpu_other.odin
package BF_DAG

import "core:mem"
import "core:sys/info"

// No portable per-thread AI. macOS ignores thread-affinity hints on Apple
// silicon, so the scheduler leaves threads to the kernel here.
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
	return false
}
