// Engine/src/Modules/BF_DAG/scheduler.odin
//
// Scheduler_Runtime plus the per-node WAITING/READY/RUNNING/COMPLETE state
// machine. Deque pop/steal/wake live here too because every transition crosses
// the runtime/worker boundary.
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

// Temporary safety mode while the lock-free multithread scheduler is being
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

// Hooks run inside begin_frame: after the per-frame node reset and
// arm_external_waiters, but before frame_active is set.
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
	// Bumped once per drained frame by the worker that observed
	// remaining_tasks reach 0, so scheduler_wait_frame can poll it instead of
	// taking a mutex every frame.
	frame_gen:            u64,
	inflight_exec:        i32,
	ready_tasks:          i32,
	remaining_tasks:      i32,
	frame_mutex:          sync.Mutex,
	frame_cond:           sync.Cond,
	wake_mutex:           sync.Mutex,
	wake_cond:            sync.Cond,
	frame_budget:         Frame_Budget,
	pre_frame_hooks:      [dynamic]Pre_Frame_Hook,
}

scheduler_reconcile_ready :: proc(runtime: ^Scheduler_Runtime) -> i32 {
	ready: i32 = 0
	for i in 0 ..< len(runtime.deques) {
		t := sync.atomic_load(&runtime.deques[i].top)
		b := sync.atomic_load(&runtime.deques[i].bottom)
		if b > t do ready += b - t
	}
	sync.atomic_store(&runtime.ready_tasks, ready)
	return ready
}

// Registering a nil runtime or callback is a silent no-op; hooks fire in
// registration order.
scheduler_register_pre_frame_hook :: proc(
	runtime: ^Scheduler_Runtime,
	hook: Core.Scheduler_Pre_Frame_Hook,
	user_data: rawptr,
) -> bool {
	if runtime == nil || hook == nil do return false
	append(&runtime.pre_frame_hooks, Pre_Frame_Hook{callback = hook, user_data = user_data})
	return true
}

// Must be called with external_mutex NOT held: hooks acquire it themselves
// through scheduler_external_wait.
scheduler_invoke_pre_frame_hooks :: proc(runtime: ^Scheduler_Runtime) {
	if runtime == nil do return
	for &h in runtime.pre_frame_hooks {
		if h.callback != nil do h.callback(rawptr(runtime), h.user_data)
	}
}

scheduler_ready_dec :: proc(runtime: ^Scheduler_Runtime) {
	for {
		old := sync.atomic_load(&runtime.ready_tasks)
		if old <= 0 do return

		prev := sync.atomic_compare_exchange_strong(&runtime.ready_tasks, old, old - 1)
		if prev == old do return
	}
}

// Every path that makes a node runnable must call this after enqueueing it, or
// parked workers only notice via WORKER_PARK_WAIT. `all` broadcasts (frame
// start: the roots sit on worker 0's deque and must be stolen); a single
// signal is enough for an individual push.
@(private = "package")
scheduler_wake_workers :: proc(runtime: ^Scheduler_Runtime, all: bool) {
	sync.mutex_lock(&runtime.wake_mutex)
	if all {
		sync.cond_broadcast(&runtime.wake_cond)
	} else {
		sync.cond_signal(&runtime.wake_cond)
	}
	sync.mutex_unlock(&runtime.wake_mutex)
}

// node_release_dependency releases one dependency of node_index and, when it
// was the last one, flips WAITING -> READY. Returns true when the caller must
// enqueue the node.
node_release_dependency :: proc(runtime: ^Scheduler_Runtime, node_index: int) -> bool {
	if node_index < 0 || node_index >= len(runtime.node_runtime) do return false
	rt := &runtime.node_runtime[node_index]
	if sync.atomic_sub(&rt.remaining, 1) != 1 do return false
	return sync.atomic_compare_exchange_strong(&rt.state, NODE_WAITING, NODE_READY) == NODE_WAITING
}

wake_dependents :: proc(node_index: int, runtime: ^Scheduler_Runtime, producer_worker: int) {
	dag := runtime.active_dag
	start := int(dag.dependents_start[node_index])
	count := int(dag.dependents_count[node_index])

	when SCHED_TRACE_VERBOSE {fmt.printf("SCHED wake dependents of node %d\n", node_index)}

	for k in 0 ..< count {
		dependent := int(dag.dependents_flat[start + k])
		if !node_release_dependency(runtime, dependent) do continue
		// The worker that completed this node owns its deque, so a local push
		// is safe and cheap.
		target := producer_worker
		if target < 0 || target >= runtime.worker_count do target = 0
		// Count before enqueueing: a thief may decrement immediately after
		// popping, and the matching increment must not come later.
		sync.atomic_add(&runtime.ready_tasks, 1)
		if !deque_push(&runtime.deques[target], dependent) {
			panic("BF_DAG: ready deque capacity exhausted while waking dependent")
		}
		scheduler_wake_workers(runtime, false)
	}
}

execute_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) -> bool {
	rt := &runtime.node_runtime[node_index]
	if sync.atomic_compare_exchange_strong(&rt.state, NODE_READY, NODE_RUNNING) != NODE_READY do return false
	scheduler_ready_dec(runtime)
	run_claimed_node(node_index, runtime, worker_id)
	return true
}

// run_claimed_node executes a node whose state the caller already moved to
// NODE_RUNNING. Split out of execute_node so scheduler_claim_ready can claim a
// node straight from its state without going through a deque.
run_claimed_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) {
	dag := runtime.active_dag
	rt := &runtime.node_runtime[node_index]
	sync.atomic_add(&runtime.inflight_exec, 1)
	task := &dag.task_ids[node_index]
	if task.fn != nil {
		system_ctx := Core.Scheduler_System_Context {
			frame     = runtime.active_frame,
			worker_id = worker_id,
		}
		task.fn(rawptr(&system_ctx))
	}
	// Dependents observe this completion only after the task itself returned.
	wake_dependents(node_index, runtime, worker_id)
	sync.atomic_store(&rt.state, NODE_COMPLETE)
	sync.atomic_sub(&runtime.inflight_exec, 1)
	node_complete(node_index, runtime)
}

// scheduler_claim_ready is the dispatch fallback for a node that is READY and
// counted in ready_tasks but absent from every deque (lost enqueue). Readiness
// lives on the node state, so claiming it directly keeps the frame moving.
// The caller must run the returned node with run_claimed_node.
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

// frame_complete marks the frame drained and wakes scheduler_wait_frame.
frame_complete :: proc(runtime: ^Scheduler_Runtime) {
	sync.atomic_store(&runtime.frame_active, 0)
	sync.atomic_add(&runtime.frame_gen, 1)
	sync.mutex_lock(&runtime.frame_mutex)
	sync.cond_broadcast(&runtime.frame_cond)
	sync.mutex_unlock(&runtime.frame_mutex)
}

node_complete :: proc(node_index: int, runtime: ^Scheduler_Runtime) {
	remaining_after := sync.atomic_sub(&runtime.remaining_tasks, 1) - 1
	when SCHED_TRACE_VERBOSE {
		fmt.printf("SCHED node %d completed. Remaining tasks: %d\n", node_index, remaining_after)
	}
	if remaining_after != 0 do return
	frame_complete(runtime)
}
