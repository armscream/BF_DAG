// Engine/src/Modules/BF_DAG/task.odin
//
// A compiled-DAG node. fn receives a ^Core.Scheduler_System_Context cast to
// rawptr; see run_claimed_node in scheduler.odin.
package BF_DAG

import "../../Core"

Task_Proc :: proc(ctx: rawptr)

Task :: struct {
	id:              Core.System_ID,
	name:            string,
	fn:              Task_Proc,
	read_mask:       Core.Access_Mask,
	write_mask:      Core.Access_Mask,
	simd_compatible: bool,
	state:           Task_State,
}

Task_State :: enum u8 {
	Waiting,
	Ready,
	Running,
	Complete,
}

task_conflict :: proc(a, b: ^Task) -> bool {
	if a == nil || b == nil do return false
	if Core.access_mask_intersects(a.write_mask, b.write_mask) do return true
	if Core.access_mask_intersects(a.write_mask, b.read_mask) do return true
	return Core.access_mask_intersects(a.read_mask, b.write_mask)
}
