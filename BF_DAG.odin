// Engine/src/Modules/BF_DAG/BF_DAG.odin
//
// Bifrost DAG scheduler module. Registers a Scheduler_Service with Core; the
// engine compiles the frame DAG in scheduler_build(), then drives
// begin_frame / run / wait each tick and calls destroy on unload.
package BF_DAG

import "core:log"
import "core:sys/info"
import "../../Core"

// === MODULE_IDENTITY (parsed by rbs) ===
IDENTITY :: Core.Lib_Descriptor {
	api_version      = Core.LIB_API_VERSION,
	name             = "BF_DAG",
	version          = Core.Version{0, 0, 1},
	author           = "armscream",
	description      = "Directed Acyclic Graph task and systems scheduler — lock-free parallel work-stealing runtime.",
	component_kind   = .Module,
	type             = .Scheduler,
	flags            = {.Runtime, .Provides_Service},
	capabilities     = {.Custom},
	dependencies     = {},
	dependency_count = 0,
}
// === END MODULE_IDENTITY ===

MODULE_API := Core.LIB_API {
	descriptor = IDENTITY,
	load       = module_load,
	register   = module_register,
	activate   = module_activate,
	deactivate = module_deactivate,
	unload     = module_unload,
}

when #config(BUILDING_BF_DAG_DLL, false) {
	@(export)
	bifrost_lib_get_api :: proc() -> ^Core.LIB_API {
		return &MODULE_API
	}
}

module_load :: proc(ctx: ^Core.Lib_Context) -> bool {
	_ = ctx
	context.logger = log.create_console_logger()
	log.info("[DAG] loaded")
	return true
}

module_register :: proc(ctx: ^Core.Lib_Context) -> bool {
	cpu := detect_cpu_info()

	service := new_scheduler_service(cpu)
	if service == nil {
		log.error("[DAG] failed to allocate scheduler service")
		return false
	}

	api_raw := Core.lib_context_query(
		ctx,
		Core.CORE_LIB_INTERFACE_COMPONENT_REGISTRATION,
		Core.COMPONENT_REGISTRATION_API_VERSION,
	)
	if api_raw == nil {
		log.error("[DAG] component_registration interface unavailable")
		destroy_scheduler_service(rawptr(service))
		return false
	}
	api := cast(^Core.Component_Registration_API)api_raw

	sreg := Core.Service_Registration {
		name     = SCHEDULER_SERVICE_NAME,
		instance = cast(rawptr)service,
		destroy  = destroy_scheduler_service,
	}
	if !api.add_service(ctx, sreg) {
		log.error("[DAG] failed to register scheduler service")
		destroy_scheduler_service(rawptr(service))
		return false
	}

	log.infof("[DAG] scheduler service registered (%d workers)", service_worker_count(service))
	return true
}

module_activate :: proc(ctx: ^Core.Lib_Context) -> bool {
	_ = ctx
	log.info("[DAG] activated — DAG compiles after every module is registered.")
	return true
}

module_deactivate :: proc(ctx: ^Core.Lib_Context) {
	_ = ctx
}

module_unload :: proc(ctx: ^Core.Lib_Context) {
	_ = ctx
	log.info("[DAG] unloaded")
}

// detect_cpu_info sizes the worker pool from the host's logical core count.
detect_cpu_info :: proc() -> CPU_Info {
	physical, logical, ok := info.cpu_core_count()
	if !ok || logical <= 0 {
		logical = 4
		physical = 4
	}
	if physical <= 0 do physical = logical
	return CPU_Info {
		logical_cores  = logical,
		physical_cores = physical,
	}
}

service_worker_count :: proc(service: ^Core.Scheduler_Service) -> int {
	if service == nil || service.instance == nil do return 0
	runtime := cast(^Scheduler_Runtime)service.instance
	return runtime.worker_count
}
