// Engine/src/Modules/BF_DAG/scheduler.odin
//
// Scheduler_Runtime plus the per-node WAITING/READY/RUNNING/COMPLETE state
// machine. Deque pop/steal/wake live here too because every transition crosses
// the runtime/worker boundary.
package BF_DAG

import "../../Core"
import "core:container/queue"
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

// Single-build tuning. These are compile-time defaults, not a per-CPU binary;
// the runtime feature/topology detection in cpu.odin picks the actual plan.
SCHED_PIN_WORKERS :: #config(BF_DAG_PIN_WORKERS, true)
SCHED_NUMA_AWARE :: #config(BF_DAG_NUMA_AWARE, true)
SCHED_PROFILE_COSTS :: #config(BF_DAG_PROFILE_COSTS, true)

WORKER_SPIN_ITERS :: 64
PARALLEL_FOR_SLOTS :: 4
// Cost sampling stride: each node is timed once every COST_SAMPLE_STRIDE
// frames instead of every frame, cutting get_time_ns overhead ~8x while still
// refreshing the critical-path model on a rolling window.
COST_SAMPLE_STRIDE :: 8

// Padded so the counters do not share a cache line: every completion touches
// remaining_tasks while every wake touches frame_active/parked_workers.
Node_Runtime :: struct #align(64) {
	remaining: i32,
	state:     i32,
	_pad:      [56]u8,
}

NODE_WAITING :: i32(0)
NODE_READY :: i32(1)
NODE_RUNNING :: i32(2)
NODE_COMPLETE :: i32(3)

Idle_Slot :: struct #align(64) {
	epoch: u64,
	_pad:  [56]u8,
}

// Parallel_For_Slot is a tiny fork/join request. active: 0 free, 1 reserved
// (fields being filled), 2 published. Helpers only join at 2.
Parallel_For_Slot :: struct #align(64) {
	next:   i32,
	end:    i32,
	grain:  i32,
	active: i32,
	inside: i32,
	fn:     Core.Scheduler_Parallel_For_Proc,
	user:   rawptr,
	_pad:   [28]u8,
}

// Hooks run inside begin_frame: after the per-frame node reset and
// arm_external_waiters, but before frame_active is set.
Pre_Frame_Hook :: struct {
	callback:  Core.Scheduler_Pre_Frame_Hook,
	user_data: rawptr,
}

Scheduler_Runtime :: struct #align(64) {
	allocator:            mem.Allocator,
	cpu:                  CPU_Info,
	worker_count:         int,
	workers:              []Worker_Context,
	threads:              []^thread.Thread,
	worker_cpu:           []int,
	idle_epoch:           []Idle_Slot,
	node_runtime:         [dynamic]Node_Runtime,
	external_nodes:       External_Node_Map,
	external_mutex:       sync.Mutex,
	external_ready:       queue.Queue(int),
	external_ready_mutex: sync.Mutex,
	deques:               []Work_Deque,
	active_dag:           ^Frame_DAG,
	compiled_dag:         Frame_DAG,
	active_frame:         ^Core.Scheduler_Frame,
	frame_active:         i32,
	_pad_frame_active:    [60]u8,
	frame_epoch:          u64,
	_pad_frame_epoch:     [56]u8,
	inflight_exec:        i32,
	_pad_inflight:        [60]u8,
	remaining_tasks:      i32,
	_pad_remaining:       [60]u8,
	external_pending:     i32,
	_pad_external:        [60]u8,
	parked_workers:       i32,
	_pad_parked:          [60]u8,
	frame_gen:            u64,
	_pad_frame_gen:       [56]u8,
	// 1 while the pool is alive. Read by worker threads.
	running:              i32,
	workers_started:      bool,
	frame_mutex:          sync.Mutex,
	frame_cond:           sync.Cond,
	wake_mutex:           sync.Mutex,
	wake_cond:            sync.Cond,
	frame_budget:         Frame_Budget,
	pre_frame_hooks:      [dynamic]Pre_Frame_Hook,
	cost_refresh_epoch:   u64,
	budget_tick:          int,
	parallel_slots:       [PARALLEL_FOR_SLOTS]Parallel_For_Slot,
	parallel_active:      i32,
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

// Every path that makes a node runnable calls this after enqueueing it. `all`
// broadcasts (frame start: roots sit on worker 0's deque and must be stolen);
// a single signal is enough for an individual push.
//
// The early parked_workers check is race-free because the worker increments
// parked_workers (seq-cst) before re-checking the predicate, and the producer
// publishes the predicate before loading parked_workers (seq-cst): one side
// always observes the other.
@(private = "package")
scheduler_wake_workers :: proc(runtime: ^Scheduler_Runtime, all: bool) {
	if runtime == nil do return
	if sync.atomic_load(&runtime.parked_workers) == 0 do return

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
	if sync.atomic_sub_explicit(&rt.remaining, 1, .Acq_Rel) != 1 do return false
	return sync.atomic_compare_exchange_strong_explicit(
		&rt.state,
		NODE_WAITING,
		NODE_READY,
		.Acq_Rel,
		.Relaxed,
	) == NODE_WAITING
}

wake_dependents :: proc(node_index: int, runtime: ^Scheduler_Runtime, producer_worker: int) {
	dag := runtime.active_dag
	start := int(dag.dependents_start[node_index])
	count := int(dag.dependents_count[node_index])

	when SCHED_TRACE_VERBOSE {fmt.printf("SCHED wake dependents of node %d\n", node_index)}

	// Collect the nodes this completion released, then push in descending rank
	// (least critical first) so the owner's LIFO pop executes rank 0, the
	// critical path, first.
	ready_buffer: [64]int
	ready_count := 0
	for k in 0 ..< count {
		dependent := int(dag.dependents_flat[start + k])
		if !node_release_dependency(runtime, dependent) do continue

		if ready_count < len(ready_buffer) {
			ready_buffer[ready_count] = dependent
			ready_count += 1
		} else {
			// Rare overflow: push immediately rather than allocate.
			target := producer_worker
			if target < 0 || target >= runtime.worker_count do target = 0
			if !deque_push(&runtime.deques[target], dependent) {
				panic("BF_DAG: ready deque capacity exhausted while waking dependent")
			}
		}
	}

	if ready_count > 0 {
		sort_ready_desc(ready_buffer[:ready_count], dag.priority)
		// The worker that completed this node owns its deque, so a local push is
		// safe and cheap.
		target := producer_worker
		if target < 0 || target >= runtime.worker_count do target = 0
		for i in 0 ..< ready_count {
			if !deque_push(&runtime.deques[target], ready_buffer[i]) {
				panic("BF_DAG: ready deque capacity exhausted while waking dependent")
			}
		}
		// Wake for the batch: one node needs one worker, several ready nodes
		// should fan out across the pool instead of serialising on the producer.
		scheduler_wake_workers(runtime, ready_count > 1)
	}
}

// sort_ready_desc orders the released dependents by descending priority (largest
// priority value first, i.e. least critical first) so the owner's LIFO pop runs
// rank 0, the critical path, first. Heapsort is O(k log k) and allocation-free;
// the old insertion sort was O(k²) per completion for high fan-out nodes.
sort_ready_desc :: proc(buf: []int, priority: []u32) {
	n := len(buf)
	if n < 2 do return

	// Build a max-heap keyed by priority value.
	for start := n/2 - 1; start >= 0; start -= 1 {
		sift_down_max(buf, priority, start, n)
	}
	// Repeatedly move the current maximum to the end.
	for end := n - 1; end > 0; end -= 1 {
		buf[0], buf[end] = buf[end], buf[0]
		sift_down_max(buf, priority, 0, end)
	}
}

@(private)
sift_down_max :: proc(buf: []int, priority: []u32, root, n: int) {
	i := root
	for {
		child := 2*i + 1
		if child >= n do break
		if child+1 < n && priority[buf[child+1]] > priority[buf[child]] do child += 1
		if priority[buf[child]] <= priority[buf[i]] do break
		buf[i], buf[child] = buf[child], buf[i]
		i = child
	}
}

execute_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) -> bool {
	rt := &runtime.node_runtime[node_index]
	if sync.atomic_compare_exchange_strong_explicit(
		&rt.state,
		NODE_READY,
		NODE_RUNNING,
		.Acq_Rel,
		.Relaxed,
	) != NODE_READY {
		return false
	}
	run_claimed_node(node_index, runtime, worker_id)
	return true
}

@(private)
cost_sample_frame :: #force_inline proc(node_index: int, runtime: ^Scheduler_Runtime) -> bool {
	return u64(node_index % COST_SAMPLE_STRIDE) == runtime.cost_refresh_epoch % COST_SAMPLE_STRIDE
}

// run_claimed_node executes a node whose state the caller already moved to
// NODE_RUNNING.
run_claimed_node :: proc(node_index: int, runtime: ^Scheduler_Runtime, worker_id: int) {
	dag := runtime.active_dag
	rt := &runtime.node_runtime[node_index]
	sync.atomic_add_explicit(&runtime.inflight_exec, 1, .Acq_Rel)

	fn := dag.task_fns[node_index]
	start_ns: u64
	if SCHED_PROFILE_COSTS && fn != nil && cost_sample_frame(node_index, runtime) {
		start_ns = get_time_ns()
	}

	if fn != nil {
		system_ctx := Core.Scheduler_System_Context {
			frame     = runtime.active_frame,
			worker_id = worker_id,
		}
		fn(rawptr(&system_ctx))
	}

	if start_ns != 0 {
		elapsed_ms := f32(get_time_ns() - start_ns) / f32(1_000_000.0)
		dag.cost_estimate[node_index] = dag.cost_estimate[node_index] * 0.85 + elapsed_ms * 0.15
	}

	// Dependents observe this completion only after the task itself returned.
	wake_dependents(node_index, runtime, worker_id)
	sync.atomic_store_explicit(&rt.state, NODE_COMPLETE, .Release)
	sync.atomic_sub_explicit(&runtime.inflight_exec, 1, .Acq_Rel)
	node_complete(node_index, runtime)
}

// frame_complete marks the frame drained and wakes scheduler_wait_frame.
frame_complete :: proc(runtime: ^Scheduler_Runtime) {
	sync.atomic_store_explicit(&runtime.frame_active, 0, .Release)
	sync.atomic_add_explicit(&runtime.frame_gen, 1, .Acq_Rel)
	sync.mutex_lock(&runtime.frame_mutex)
	sync.cond_broadcast(&runtime.frame_cond)
	sync.mutex_unlock(&runtime.frame_mutex)
}

node_complete :: proc(node_index: int, runtime: ^Scheduler_Runtime) {
	remaining_after := sync.atomic_sub_explicit(&runtime.remaining_tasks, 1, .Acq_Rel) - 1
	when SCHED_TRACE_VERBOSE {
		fmt.printf("SCHED node %d completed. Remaining tasks: %d\n", node_index, remaining_after)
	}
	if remaining_after != 0 do return
	frame_complete(runtime)
}

// parallel_for_run_chunks claims chunks from a published slot until the range
// is exhausted. Callers and helpers share the same atomic cursor.
parallel_for_run_chunks :: proc(slot: ^Parallel_For_Slot, worker_id: int) -> bool {
	if slot == nil || slot.fn == nil do return false
	ran := false
	for {
		begin := sync.atomic_add_explicit(&slot.next, slot.grain, .Acq_Rel) - slot.grain
		if begin >= slot.end do break
		end := min(begin + slot.grain, slot.end)
		slot.fn(slot.user, int(begin), int(end), worker_id)
		ran = true
	}
	return ran
}

// scheduler_parallel_for publishes a fork/join request. The calling worker runs
// chunks itself; parked workers are woken and pick up the remainder. Fallback
// is serial if every slot is already in use (nested parallel-for depth >
// PARALLEL_FOR_SLOTS).
@(private = "package")
scheduler_parallel_for :: proc(
	runtime: ^Scheduler_Runtime,
	begin: int,
	end: int,
	grain: int,
	fn: Core.Scheduler_Parallel_For_Proc,
	user: rawptr,
	worker_id: int,
) {
	if runtime == nil || fn == nil || begin >= end do return
	effective_grain := grain
	if effective_grain < 1 do effective_grain = 1

	slot: ^Parallel_For_Slot
	for i in 0 ..< PARALLEL_FOR_SLOTS {
		candidate := &runtime.parallel_slots[i]
		// 0 -> 1 reserves the slot before any field is written.
		if sync.atomic_compare_exchange_strong_explicit(
			&candidate.active,
			0,
			1,
			.Acq_Rel,
			.Relaxed,
		) == 0 {
			slot = candidate
			break
		}
	}

	if slot == nil {
		for chunk := begin; chunk < end; chunk += effective_grain {
			fn(user, chunk, min(chunk + effective_grain, end), worker_id)
		}
		return
	}

	slot.next = i32(begin)
	slot.end = i32(end)
	slot.grain = i32(effective_grain)
	slot.fn = fn
	slot.user = user
	slot.inside = 1 // the caller is a participant

	// Publish, then wake parked workers.
	sync.atomic_store_explicit(&slot.active, 2, .Release)
	sync.atomic_add_explicit(&runtime.parallel_active, 1, .Acq_Rel)
	scheduler_wake_workers(runtime, true)

	parallel_for_run_chunks(slot, worker_id)

	// Wait for helpers that already joined. A helper that observes active == 2
	// after the caller's wait re-checks active and bails out if the slot was
	// retired, so a late joiner cannot run against a reused slot.
	for sync.atomic_load_explicit(&slot.inside, .Acquire) > 1 {
		sync.cpu_relax()
		thread.yield()
	}

	sync.atomic_sub_explicit(&runtime.parallel_active, 1, .Acq_Rel)
	sync.atomic_store_explicit(&slot.active, 0, .Release)
}
