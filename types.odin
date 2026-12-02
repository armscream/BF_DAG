// Engine/src/Modules/BF_DAG/types.odin
//
// BF_DAG-private types. The cross-ABI scheduler types live in Core/scheduler.odin.
package BF_DAG

import "../../Core"

// systems is borrowed (the caller owns the storage); dependencies is owned by
// BF_DAG and freed once compile_frame_dag returns.
System_Registry :: struct {
	systems:      []Core.System_Entry,
	dependencies: [dynamic]Core.System_Dependency,
}

CPU_Info :: struct {
	logical_cores:  int,
	physical_cores: int,
}
