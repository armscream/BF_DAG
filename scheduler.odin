// Engine/src/Modules/BF_DAG/scheduler.odin
//
// Scheduler_Runtime and the per-node runtime state that drives the
// ready/claimed/completed state machine. Most of the heavy logic
// (deque pop, steal, execute, wake) also lives here because the
// transitions cross the runtime / worker boundary; splitting it
// across files would just create an artificial seam.
//
// Ported from DagScheduler/Scheduler.odin (Ymir engine). The runtime
// data layout is unchanged; only the system callback signature moved
// from (world, engine, dt) to (rawptr -> Scheduler_Frame).
package BF_DAG

import "../../Core"
import "core:container/queue"
import "core:fmt"
import "core:mem"
import "core:sync"
import "core:thread"

SCHED_TRACE_SUMMARY :: false
SCHED_TRACE_WARN :: true
SCHED_TRACE_VERBOSE :: false
SCHED_TRACE :: SCHED_TRACE_VERBOSE

// Temporary safety mode while lock-free multithread scheduler is being
// stabilized.
SCHED_FORCE_SINGLE_THREAD :: false
SCHED_ENABLE_STEALING :: true

Node_Runtime :: struct {
	remaining: i32,
	state:     i32,
}

NODE_WAITING :: i32(0)
NODE_READY :: i32(1)
NODE_RUNNING :: i32(2)
NODE_COMPLETE :: i32(3)

// Pre_Frame_Hook is the ABI for hooks registered via
// scheduler_register_pre_frame_hook. They run inside begin_frame,
// after per-frame node reset + arm_external_waiters and BEFORE the
// frame becomes active (frame_active=1). Hooks are the supported
// way for modules to attach per-frame external waits (e.g. the
// GPU completion fence gating the next frame's Render_Upload).
Pre_Frame_Hook :: struct {
	callback:  Core.Scheduler_Pre_Frame_Hook,
	user_data: rawptr,
}

Scheduler_Runtime :: struct {
	allocator:            mem.Allocator,
	worker_count:         int,
	workers:              []Worker_Context,
	threads:              []^thread.Thread,
	node_runtime:         [dynamic]Node_Runtime,
	external_nodes:       External_Node_Map,
	external_mutex:       sync.Mutex,
	external_ready:       queue.Queue(int),
	external_ready_mutex: sync.Mutex,
	deques:               []Work_Deque,
	active_dag:           ^Frame_DAG,
	compiled_dag:         Frame_DAG,
	active_frame:         ^Core.Scheduler_Frame,
	global_tick:          u64,
	current_pass:         i32,
	next_worker:          int,
	running:              bool,
	workers_started:      bool,
	frame_active:         i32,
	// frame_gen is bumped exactly once per drained frame, by the worker
	// that observed remaining_tasks reach 0. The main thread reads it
	// in scheduler_wait_frame instead of taking a mutex on every frame.
	frame_gen:            u64,
	inflight_exec:        i32,
	ready_tasks:          i32,
	remaining_tasks:      i32,
	frame_mutex:          sync.Mutex,
	frame_cond:           sync.Cond,
	wake_mutex:           sync.Mutex,
	wake_cond:            sync.Cond,
	frame_budget:         Frame_Budget,
	// pre_frame_hooks fire at the top of each frame, between
	// arm_external_waiters and frame_active=1. They let modules
	// attach per-frame external waits without leaking BF_DAG package
	// boundaries (the registration API lives on the Scheduler_Service
	// vtable in Core).
	pre_frame_hooks:      [dynamic]Pre_Frame_Hook,
}

scheduler_reconcile_ready :: proc(runtime: ^Scheduler_Runtime) -> i32 {
	ready: i32 = 0

	for i in 0 ..< len(runtime.deques) {
		t := sync.atomic_load(&runtime.deques[i].top)
		b := sync.atomic_load(&runtime.deques[i].bottom)
		if b > t {
			ready += b - t
		}
	}

	sync.atomic_store(&runtime.ready_tasks, ready)
	return ready
}

// scheduler_register_pre_frame_hook appends a hook to the runtime's
// pre_frame_hooks list. Hooks run inside begin_frame, after the
// per-frame node reset + arm_external_waiters and BEFORE the frame
// becomes active. Multiple hooks fire in registration order; a nil
// callback or a nil runtime are silent no-ops. Returns true on success.
scheduler_register_pre_frame_hook :: proc(
	runtime: ^Scheduler_Runtime,
	hook: Core.Scheduler_Pre_Frame_Hook,
	user_data: rawptr,
) -> bool {
	if runtime == nil || hook == nil do return false
	append(&runtime.pre_frame_hooks, Pre_Frame_Hook{callback = hook, user_data = user_data})
	return true
}

// scheduler_invoke_pre_frame_hooks fires every registered hook. Must
// be called inside begin_frame with external_mutex NOT held (hooks
// themselves acquire it through scheduler_external_wait).
scheduler_invoke_pre_frame_hooks :: proc(runtime: ^Scheduler_Runtime) {
	if runtime == nil do return
	for &h in runtime.pre_frame_hooks {
		if h.callback != nil do h.callback(rawptr(runtime), h.user_data)
	}
}

scheduler_ready_inc :: proc(runtime: ^Scheduler_Runtime) {
	sync.atomic_add(&runtime.ready_tasks, 1)
}

scheduler_ready_dec :: proc(runtime: ^Scheduler_Runtime) {
	for {
		old := sync.atomic_load(&runtime.ready_tasks)
		if old <= 0 do return

		prev := sync.atomic_compare_exchange_strong(&runtime.ready_tasks, old, old - 1)
		if prev == old do return
	}
}

//* Inject Task (from frame graph / system builder)
scheduler_submit_node :: proc(runtime: ^Scheduler_Runtime, node_index: int, worker_id: int) {
	if node_index < 0 || node_index >= len(runtime.node_runtime) do return
	rt := &runtime.node_runtime[node_index]
	if sync.atomic_compare_exchange_strong(&rt.state, NODE_WAITING, NODE_READY) != NODE_WAITING do return

	wid := worker_id // local copy
	if wid < 0 || wid >= runtime.worker_count do wid = 0
	sync.atomic_add(&runtime.ready_tasks, 1)
	if !deque_push(&runtime.deques[wid], node_index) {
		panic("BF_DAG: ready deque capacity exhausted")
	}
}

//* Steal Interface (used by workers)
scheduler_steal :: proc(runtime: ^Scheduler_Runtime, thief_id: int) -> int {
	for i in 0 ..< runtime.worker_count {
		if i == thief_id do continue
		idx, ok := deque_steal(&runtime.deques[i])
		if ok do return idx
	}
	return -1
}

//* WORKER ACCESS HELPERS
scheduler_get_worker :: proc(runtime: ^Scheduler_Runtime, id: int) -> ^Worker_Context {
	if id < 0 do return nil
	if id >= runtime.worker_count do return nil
	return &runtime.workers[id]
}

wake_dependents :: proc(node_index: int, runtime: ^Scheduler_Runtime, producer_worker: int) {
	dag := runtime.active_dag
	start := int(dag.dependents_start[node_index])
	count := int(dag.dependents_count[node_index])

	when SCHED_TRACE_VERBOSE {fmt.printf("SCHED wake dependents of node %d\n", node_index)}

	for k in 0 ..< count {
		dependent := int(dag.dependents_flat[start + k])
		rt := &runtime.node_runtime[dependent]
		previous := sync.atomic_sub(&rt.remaining, 1)
		if previous != 1 do continue
		// This predecessor was the final dependency.
		if sync.atomic_compare_exchange_strong(&rt.state, NODE_WAITING, NODE_READY) != NODE_WAITING do continue
		//* IMPORTANT:
		// The worker that just completed this node owns it's deque, so pushing here is safe and
		// extremely cheap.
		target := producer_worker
		if target < 0 || target >= runtime.worker_count do target = 0
		// Count before enqueueing: a worker that steals and executes the node
		// immediately calls scheduler_ready_dec, which must not run before the
		// matching increment or the counter stays permanently inflated.
		sync.atomic_add(&runtime.ready_tasks, 1)
		if !deque_push(&runtime.deques[target], dependent) {
			panic("BF_DAG: ready deque capacity exhausted while waking dependent")
		}
	}
}

execute_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) -> bool {
	rt := &runtime.node_runtime[node_index]
	// Ready -> Running.
	if sync.atomic_compare_exchange_strong(&rt.state, NODE_READY, NODE_RUNNING) != NODE_READY do return false
	scheduler_ready_dec(runtime)
	run_claimed_node(node_index, runtime, worker_id)
	return true
}

// run_claimed_node executes a node whose state the caller already moved to
// NODE_RUNNING. Split out of execute_node so the dispatch fallback
// (scheduler_claim_ready) can claim a node straight from its state without
// double-claiming through the deque.
run_claimed_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) {
	dag := runtime.active_dag
	rt := &runtime.node_runtime[node_index]
	sync.atomic_add(&runtime.inflight_exec, 1)
	task := &dag.task_ids[node_index]
	if task.fn != nil {
		system_ctx := Core.Scheduler_System_Context{
			frame = runtime.active_frame,
			worker_id = worker_id,
		}
		task.fn(rawptr(&system_ctx))
	}
	// All dependents observe this completion only after the task itself has returned.
	wake_dependents(node_index, runtime, worker_id)
	sync.atomic_store(&rt.state, NODE_COMPLETE)
	sync.atomic_sub(&runtime.inflight_exec, 1)
	node_complete(node_index, runtime)
}

// scheduler_claim_ready is the dispatch fallback for a node that is READY and
// counted in ready_tasks but is no longer present in any worker deque (a lost
// enqueue). Readiness lives on the node state, so the scheduler can always
// recover by claiming that state directly instead of stalling the frame. The
// caller must run the returned node with run_claimed_node. Returns -1 when no
// node is claimable.
scheduler_claim_ready :: proc(runtime: ^Scheduler_Runtime) -> int {
	dag := runtime.active_dag
	if dag == nil do return -1
	for i in 0 ..< len(dag.task_ids) {
		rt := &runtime.node_runtime[i]
		if sync.atomic_load(&rt.state) != NODE_READY do continue
		if sync.atomic_compare_exchange_strong(&rt.state, NODE_READY, NODE_RUNNING) == NODE_READY {
			scheduler_ready_dec(runtime)
			return i
		}
	}
	return -1
}

node_complete :: proc(node_index: int, runtime: ^Scheduler_Runtime) {
	remaining_before := sync.atomic_sub(&runtime.remaining_tasks, 1)
	remaining_after := remaining_before - 1
	when SCHED_TRACE_VERBOSE {fmt.printf(
			"SCHED node %d completed. Remaining tasks: %d\n",
			node_index,
			remaining_after,
		)}
	if remaining_after != 0 do return
	sync.atomic_store(&runtime.frame_active, 0)
	sync.atomic_add(&runtime.frame_gen, 1)
	sync.mutex_lock(&runtime.frame_mutex)
	sync.cond_broadcast(&runtime.frame_cond)
	sync.mutex_unlock(&runtime.frame_mutex)
}
