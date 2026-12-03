#+build windows
// Engine/src/Modules/BF_DAG/cpu_windows.odin
package BF_DAG

import "core:mem"
import "core:sys/windows"

// The installed Odin windows package may not expose the CPU-set API yet, so
// resolve the two kernel32 entry points dynamically. Dynamic lookup also keeps
// the binary loadable on Windows versions that predate the API (the topology
// falls back to GetSystemInfo below).
Sys_CpuSet_Info_Proc :: #type proc "system" (
	Information: ^BF_SYSTEM_CPU_SET_INFORMATION,
	BufferLength: windows.ULONG,
	ReturnedLength: ^windows.ULONG,
	Process: windows.HANDLE,
	Flags: windows.ULONG,
) -> windows.BOOL

Set_Thread_CpuSets_Proc :: #type proc "system" (
	Thread: windows.HANDLE,
	CpuSetIds: ^windows.ULONG,
	CpuSetIdCount: windows.ULONG,
) -> windows.BOOL

cpu_windows_api :: proc() -> (get_info: Sys_CpuSet_Info_Proc, set_cpu_sets: Set_Thread_CpuSets_Proc) {
	kernel32 := windows.GetModuleHandleA("kernel32.dll")
	if kernel32 == nil do return nil, nil
	get_info = cast(Sys_CpuSet_Info_Proc)windows.GetProcAddress(kernel32, "GetSystemCpuSetInformation")
	set_cpu_sets = cast(Set_Thread_CpuSets_Proc)windows.GetProcAddress(kernel32, "SetThreadSelectedCpuSets")
	return
}

BF_CPU_SET_INFORMATION_TYPE :: enum u32 {
	CpuSetInformation = 0,
}

// Layout mirrors SYSTEM_CPU_SET_INFORMATION from processthreadsapi.h. The flag
// bit-field is unused here, so a plain byte keeps the layout identical.
BF_SYSTEM_CPU_SET_INFORMATION :: struct {
	Size: windows.DWORD,
	Type: BF_CPU_SET_INFORMATION_TYPE,
	using _: struct #raw_union {
		CpuSet: struct {
			Id:                    windows.DWORD,
			Group:                 windows.WORD,
			LogicalProcessorIndex: u8,
			CoreIndex:             u8,
			LastLevelCacheIndex:   u8,
			NumaNodeIndex:         u8,
			EfficiencyClass:       u8,
			Flags:                 u8,
			Reserved:              u32,
			AllocationTag:         u64,
		},
	},
}

// cpu_platform_topology uses GetSystemCpuSetInformation so one query yields
// the processor group, physical core, NUMA node, efficiency class and CPU-set
// id for every logical processor. This works above the 64-logical-processor
// group limit; the fallback does not.
cpu_platform_topology :: proc(allocator: mem.Allocator) -> ([]CPU_Node, int) {
	get_info, _ := cpu_windows_api()
	if get_info == nil {
		return cpu_platform_topology_fallback(allocator)
	}

	length: windows.ULONG

	get_info(nil, 0, &length, windows.GetCurrentProcess(), 0)
	if length == 0 || length > 1 * 1024 * 1024 {
		return cpu_platform_topology_fallback(allocator)
	}

	buffer := make([]u8, int(length), allocator)
	ok := get_info(
		cast(^BF_SYSTEM_CPU_SET_INFORMATION)raw_data(buffer),
		length,
		&length,
		windows.GetCurrentProcess(),
		0,
	)
	if !ok {
		delete(buffer, allocator)
		return cpu_platform_topology_fallback(allocator)
	}

	nodes: [dynamic]CPU_Node
	nodes = make([dynamic]CPU_Node, 0, 64, allocator)
	max_numa := 0

	offset: int
	for offset < int(length) {
		if offset + size_of(BF_SYSTEM_CPU_SET_INFORMATION) > int(length) do break
		entry := cast(^BF_SYSTEM_CPU_SET_INFORMATION)raw_data(buffer[offset:])
		if entry.Size == 0 do break

		if entry.Type == .CpuSetInformation {
			node := CPU_Node {
				logical_index    = int(entry.CpuSet.Id),
				processor_index  = int(entry.CpuSet.LogicalProcessorIndex),
				group            = int(entry.CpuSet.Group),
				core             = int(entry.CpuSet.CoreIndex),
				numa_node        = int(entry.CpuSet.NumaNodeIndex),
				efficiency_class = int(entry.CpuSet.EfficiencyClass),
				cpu_set_id       = u32(entry.CpuSet.Id),
			}
			append(&nodes, node)
			max_numa = max(max_numa, node.numa_node)
		}
		offset += int(entry.Size)
	}

	delete(buffer, allocator)
	if len(nodes) == 0 {
		delete(nodes)
		return cpu_platform_topology_fallback(allocator)
	}
	return nodes[:], max_numa + 1
}

cpu_platform_topology_fallback :: proc(allocator: mem.Allocator) -> ([]CPU_Node, int) {
	sys_info: windows.SYSTEM_INFO
	windows.GetSystemInfo(&sys_info)

	count := int(sys_info.dwNumberOfProcessors)
	if count <= 0 do count = 1

	nodes := make([]CPU_Node, count, allocator)
	for i in 0 ..< count {
		nodes[i] = CPU_Node {
			logical_index    = i,
			processor_index  = i,
			group            = 0,
			core             = i,
			numa_node        = 0,
			efficiency_class = 0,
			cpu_set_id       = u32(i),
		}
	}
	return nodes, 1
}

// cpu_platform_pin_current_thread pins the calling thread to one logical
// processor. CPU sets handle multi-group systems; SetThreadAffinityMask is the
// fallback for Windows versions that predate the CPU-set API.
cpu_platform_pin_current_thread :: proc(node: CPU_Node) -> bool {
	thread := windows.GetCurrentThread()

	_, set_cpu_sets := cpu_windows_api()
	if set_cpu_sets != nil {
		id := windows.ULONG(node.cpu_set_id)
		if set_cpu_sets(thread, &id, 1) {
			return true
		}
	}

	mask := windows.DWORD_PTR(1) << uint(node.processor_index % 64)
	return windows.SetThreadAffinityMask(thread, mask) != 0
}
