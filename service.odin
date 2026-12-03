// Engine/src/Modules/BF_DAG/service.odin
//
// Scheduler_Service vtable implementation. module_register() builds it and
// registers it with Core under SCHEDULER_SERVICE_NAME; Core's service registry
// owns the allocation and calls destroy_scheduler_service on unload.
package BF_DAG

import "../../Core"
import "core:log"
import "core:mem"

SCHEDULER_SERVICE_NAME :: Core.BF_DAG_SCHEDULER_SERVICE_NAME

service_build :: proc(
	service: ^Core.Scheduler_Service,
	systems_ptr: rawptr,
	systems_count: int,
	deps_ptr: rawptr,
	deps_count: int,
	allocator: mem.Allocator,
) -> bool {
	if service == nil || service.instance == nil {
		log.error("[DAG] service_build: null service or instance")
		return false
	}

	runtime := cast(^Scheduler_Runtime)service.instance

	systems: []Core.System_Entry = nil
	if systems_ptr != nil && systems_count > 0 {
		systems = (cast([^]Core.System_Entry)systems_ptr)[:systems_count]
	}
	deps: []Core.System_Dependency = nil
	if deps_ptr != nil && deps_count > 0 {
		deps = (cast([^]Core.System_Dependency)deps_ptr)[:deps_count]
	}

	// The registry's backing arrays are owned by the caller; we only copy the
	// dependency list so compile_frame_dag can take it as a borrowed slice.
	registry := System_Registry {
		systems      = systems,
		dependencies = make([dynamic]Core.System_Dependency, 0, len(deps), allocator),
	}
	append(&registry.dependencies, ..deps)

	scheduler_compile_frame(runtime, &registry)

	delete(registry.dependencies)
	return true
}

service_begin_frame :: proc(service: ^Core.Scheduler_Service, frame_ptr: rawptr) {
	if service == nil || service.instance == nil do return
	if frame_ptr == nil {
		log.error("[DAG] service_begin_frame: null frame")
		return
	}
	runtime := cast(^Scheduler_Runtime)service.instance
	scheduler_begin_frame(runtime, cast(^Core.Scheduler_Frame)frame_ptr)
}

service_run :: proc(service: ^Core.Scheduler_Service) {
	if service == nil || service.instance == nil do return
	scheduler_run_main_worker(cast(^Scheduler_Runtime)service.instance)
}

service_wait :: proc(service: ^Core.Scheduler_Service) {
	if service == nil || service.instance == nil do return
	scheduler_wait_frame(cast(^Scheduler_Runtime)service.instance)
}

service_start_workers :: proc(service: ^Core.Scheduler_Service) {
	if service == nil || service.instance == nil do return
	scheduler_start_workers(cast(^Scheduler_Runtime)service.instance)
}

service_destroy :: proc(service: ^Core.Scheduler_Service) {
	if service == nil do return
	if service.instance != nil {
		runtime := cast(^Scheduler_Runtime)service.instance
		scheduler_destroy(runtime)
		free(runtime, context.allocator)
		service.instance = nil
	}
}

service_external_create :: proc(service: ^Core.Scheduler_Service) -> Core.External_Node_Handle {
	if service == nil || service.instance == nil {
		return Core.EXTERNAL_NODE_HANDLE_INVALID
	}
	return scheduler_external_create(cast(^Scheduler_Runtime)service.instance)
}

service_external_destroy :: proc(service: ^Core.Scheduler_Service, handle: Core.External_Node_Handle) -> bool {
	if service == nil || service.instance == nil do return false
	scheduler_external_destroy(cast(^Scheduler_Runtime)service.instance, handle)
	return true
}

service_external_signal :: proc(service: ^Core.Scheduler_Service, handle: Core.External_Node_Handle) -> bool {
	if service == nil || service.instance == nil do return false
	return scheduler_external_signal(cast(^Scheduler_Runtime)service.instance, handle)
}

service_external_reset :: proc(service: ^Core.Scheduler_Service, handle: Core.External_Node_Handle) -> bool {
	if service == nil || service.instance == nil do return false
	return scheduler_external_reset(cast(^Scheduler_Runtime)service.instance, handle)
}

service_external_wait_for_system_name :: proc(
	service: ^Core.Scheduler_Service,
	handle: Core.External_Node_Handle,
	system_name: cstring,
) -> bool {
	if service == nil || service.instance == nil do return false
	runtime := cast(^Scheduler_Runtime)service.instance
	dag := runtime.active_dag
	if dag == nil do return false

	// compiled_dag.task_ids mirrors the registry.systems ordering used at
	// compile time, so the task index is the DAG node index. The compile step
	// also builds a name -> index map for O(1) lookups.
	target := string(system_name)
	node_index, found := dag.name_index[target]
	if !found do return false
	return scheduler_external_wait(runtime, handle, int(node_index))
}

service_register_pre_frame_hook :: proc(
	service: ^Core.Scheduler_Service,
	hook: Core.Scheduler_Pre_Frame_Hook,
	user_data: rawptr,
) -> bool {
	if service == nil || service.instance == nil do return false
	return scheduler_register_pre_frame_hook(cast(^Scheduler_Runtime)service.instance, hook, user_data)
}

service_parallel_for :: proc(
	service: ^Core.Scheduler_Service,
	begin: int,
	end: int,
	grain: int,
	fn: Core.Scheduler_Parallel_For_Proc,
	user: rawptr,
	worker_id: int,
) {
	if service == nil || service.instance == nil do return
	scheduler_parallel_for(
		cast(^Scheduler_Runtime)service.instance,
		begin,
		end,
		grain,
		fn,
		user,
		worker_id,
	)
}

// new_scheduler_service allocates the vtable + runtime. The caller registers
// the vtable with Core under SCHEDULER_SERVICE_NAME.
new_scheduler_service :: proc(cpu_override: CPU_Info = {}, worker_count: int = 0) -> ^Core.Scheduler_Service {
	cpu := cpu_override
	if len(cpu.nodes) == 0 do cpu = detect_cpu_info(context.allocator)

	block := new(Service_Block, context.allocator)
	block.runtime = new(Scheduler_Runtime, context.allocator)

	effective_worker_count := worker_count
	if effective_worker_count <= 0 {
		// Reserve one physical core for the engine/main thread and the GPU
		// driver. Logical cores (SMT siblings) add little for independent task
		// bodies and fight over shared caches.
		cores := cpu.physical_cores
		if cores <= 0 do cores = cpu.logical_cores
		effective_worker_count = max(cores - 1, 1)
	}

	scheduler_runtime_init(block.runtime, effective_worker_count, cpu, context.allocator)

	block.vtable = Core.Scheduler_Service {
		instance                      = rawptr(block.runtime),
		build                         = service_build,
		begin_frame                   = service_begin_frame,
		run                           = service_run,
		wait                          = service_wait,
		start_workers                 = service_start_workers,
		destroy                       = service_destroy,
		worker_count                  = service_worker_count,
		external_create               = service_external_create,
		external_destroy              = service_external_destroy,
		external_signal               = service_external_signal,
		external_reset                = service_external_reset,
		external_wait_for_system_name = service_external_wait_for_system_name,
		register_pre_frame_hook       = service_register_pre_frame_hook,
		parallel_for                  = service_parallel_for,
	}

	return &block.vtable
}

// Service_Block pairs the vtable with the Scheduler_Runtime it points at. The
// vtable is the first field, so a vtable pointer casts back to the block.
Service_Block :: struct {
	vtable:  Core.Scheduler_Service,
	runtime: ^Scheduler_Runtime,
}

destroy_scheduler_service :: proc(instance: rawptr) {
	if instance == nil do return
	vtable := cast(^Core.Scheduler_Service)instance
	vtable.destroy(vtable)
	block := cast(^Service_Block)vtable
	free(block, context.allocator)
}
