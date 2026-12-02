// Engine/src/Modules/BF_DAG/public.odin
//
// Per-frame driver API. The engine calls, in order:
//   scheduler_runtime_init -> scheduler_compile_frame -> scheduler_start_workers
//   then per frame: scheduler_begin_frame -> scheduler_run_main_worker
//                   -> scheduler_wait_frame
//   and scheduler_destroy on teardown.
package BF_DAG

import "../../Core"
import hm "core:container/handle_map"
import "core:container/queue"
import "core:fmt"
import "core:mem"
import "core:sync"
import "core:thread"
import "core:time"

scheduler_compile_frame :: proc(runtime: ^Scheduler_Runtime, registry: ^System_Registry) {
	if len(runtime.node_runtime) > 0 {
		delete(runtime.node_runtime)
		runtime.node_runtime = nil
	}
	if len(runtime.compiled_dag.task_ids) > 0 {
		dag_clear(&runtime.compiled_dag, runtime.allocator)
	}

	runtime.compiled_dag = compile_frame_dag(registry, runtime.allocator)
	runtime.active_dag = &runtime.compiled_dag
	runtime.node_runtime = make(
		[dynamic]Node_Runtime,
		len(runtime.compiled_dag.task_ids),
		runtime.allocator,
	)

	for i in 0 ..< len(runtime.compiled_dag.task_ids) {
		runtime.node_runtime[i] = Node_Runtime {
			remaining = runtime.compiled_dag.dependencies_count[i],
			state     = NODE_WAITING,
		}
	}

	runtime.remaining_tasks = 0
	runtime.ready_tasks = 0

	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"BF_DAG compiled: systems=%d edges=%d\n",
			len(runtime.compiled_dag.task_ids),
			len(runtime.compiled_dag.dependencies_flat),
		)
	}
}

scheduler_runtime_init :: proc(
	runtime: ^Scheduler_Runtime,
	worker_count: int,
	allocator: mem.Allocator = context.allocator,
) {
	effective_worker_count := worker_count
	when SCHED_FORCE_SINGLE_THREAD {
		effective_worker_count = 1
	}

	runtime.allocator = allocator
	hm.dynamic_init(&runtime.external_nodes, allocator)
	err := queue.init(&runtime.external_ready, 64, allocator)
	if err != nil {panic("BF_DAG: failed to initialize external-ready queue")}
	runtime.worker_count = effective_worker_count
	runtime.running = true

	runtime.workers = make([]Worker_Context, runtime.worker_count, allocator)
	runtime.deques = make([]Work_Deque, runtime.worker_count, allocator)
	runtime.threads = make([]^thread.Thread, runtime.worker_count, allocator)

	runtime.next_worker = 0
	runtime.ready_tasks = 0
	runtime.remaining_tasks = 0
	runtime.inflight_exec = 0
	runtime.current_pass = 0
	runtime.workers_started = false
	runtime.frame_active = 0
	runtime.frame_gen = 0
	runtime.pre_frame_hooks = make([dynamic]Pre_Frame_Hook, allocator)

	// Threads are not started here, so nothing touches the runtime while it is
	// being wired up below.
	runtime.active_dag = nil

	for i in 0 ..< runtime.worker_count {
		runtime.deques[i].buffer = make([]int, DEQUE_CAPACITY, allocator)
		deque_reset(&runtime.deques[i])

		runtime.workers[i] = Worker_Context {
			id          = i,
			runtime     = nil,
			local_queue = nil,
			allocator   = allocator,
		}
	}
}

scheduler_rebind_worker_contexts :: proc(
	runtime: ^Scheduler_Runtime,
	allocator: mem.Allocator = context.allocator,
) {
	for i in 0 ..< runtime.worker_count {
		runtime.workers[i].id = i
		runtime.workers[i].runtime = runtime
		runtime.workers[i].local_queue = &runtime.deques[i]
		runtime.workers[i].allocator = allocator

		when SCHED_TRACE_VERBOSE {
			fmt.printf(
				"SCHED bind worker[%d]: runtime=%p local_queue=%p\n",
				i,
				runtime,
				runtime.workers[i].local_queue,
			)
		}
	}
}

scheduler_start_workers :: proc(runtime: ^Scheduler_Runtime) {
	if runtime.workers_started do return

	scheduler_rebind_worker_contexts(runtime)

	when SCHED_FORCE_SINGLE_THREAD {
		runtime.workers_started = true
		return
	}

	for i in 1 ..< runtime.worker_count {
		runtime.threads[i] = thread.create_and_start_with_poly_data(
			&runtime.workers[i],
			worker_thread_main,
		)
	}

	runtime.workers_started = true
}

scheduler_destroy :: proc(runtime: ^Scheduler_Runtime) {
	runtime.running = false

	sync.mutex_lock(&runtime.wake_mutex)
	sync.cond_broadcast(&runtime.wake_cond)
	sync.mutex_unlock(&runtime.wake_mutex)

	sync.mutex_lock(&runtime.frame_mutex)
	sync.cond_broadcast(&runtime.frame_cond)
	sync.mutex_unlock(&runtime.frame_mutex)

	if runtime.workers_started {
		for i in 1 ..< runtime.worker_count {
			if runtime.threads[i] != nil {
				if !thread.is_done(runtime.threads[i]) {
					thread.terminate(runtime.threads[i], 0)
				}
				thread.join(runtime.threads[i])
				thread.destroy(runtime.threads[i]) // frees the ^Thread itself
				runtime.threads[i] = nil
			}
		}
		runtime.workers_started = false
	}

	alloc := runtime.allocator

	for i in 0 ..< len(runtime.deques) {delete(runtime.deques[i].buffer, alloc)}

	// node_runtime's dynamic-array header carries runtime.allocator.
	delete(runtime.node_runtime)
	queue.destroy(&runtime.external_ready)
	hm.dynamic_destroy(&runtime.external_nodes)
	dag_clear(&runtime.compiled_dag, alloc)
	delete(runtime.pre_frame_hooks)

	delete(runtime.deques, alloc)
	delete(runtime.workers, alloc)
	delete(runtime.threads, alloc)

	runtime.active_dag = nil
}

scheduler_begin_frame :: proc(runtime: ^Scheduler_Runtime, frame: ^Core.Scheduler_Frame) {
	dag := runtime.active_dag
	if dag == nil do return

	sync.mutex_lock(&runtime.external_mutex)

	// Budget for the over-budget warning; 0 keeps the 60 Hz default.
	budget_ms := f32(16.6)
	if frame != nil && frame.target_frame_ms > 0 {
		budget_ms = frame.target_frame_ms
	}
	frame_budget_begin(runtime, budget_ms)
	runtime.active_frame = frame

	// Reset deques and counters FIRST, before anything can become runnable:
	// workers are parked on frame_active == 0, and the old order (reset after
	// arming waiters/hooks) silently dropped nodes submitted in that window.
	for i in 0 ..< len(runtime.deques) {deque_reset(&runtime.deques[i])}
	sync.atomic_store(&runtime.ready_tasks, 0)

	for i in 0 ..< len(dag.task_ids) {
		rt := &runtime.node_runtime[i]
		sync.atomic_store(&rt.remaining, dag.dependencies_count[i])
		sync.atomic_store(&rt.state, NODE_WAITING)
	}
	// External dependencies are layered on top of the compiled DAG.
	scheduler_arm_external_waiters(runtime)

	sync.mutex_unlock(&runtime.external_mutex)

	// Hooks acquire external_mutex themselves, so it MUST be released here.
	// Threads 1..N are still parked and worker 0 is not driven until `run`.
	scheduler_invoke_pre_frame_hooks(runtime)

	sync.atomic_store(&runtime.remaining_tasks, i32(len(dag.task_ids)))
	sync.atomic_store(&runtime.inflight_exec, 0)
	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"SCHED begin frame: tasks=%d workers=%d\n",
			len(dag.task_ids),
			runtime.worker_count,
		)
	}

	if len(dag.task_ids) == 0 {
		frame_complete(runtime)
		return
	}

	// Roots go on worker 0 (the engine/main thread); other workers steal them.
	// Increment per root rather than storing a total so anything a hook
	// submitted above stays accounted for.
	for i in 0 ..< len(dag.task_ids) {
		rt := &runtime.node_runtime[i]
		if sync.atomic_load(&rt.remaining) != 0 do continue
		if sync.atomic_compare_exchange_strong(&rt.state, NODE_WAITING, NODE_READY) != NODE_WAITING do continue
		if !deque_push(&runtime.deques[0], i) {panic("BF_DAG: failed to enqueue root node")}
		sync.atomic_add(&runtime.ready_tasks, 1)
	}
	// A lost decrement can leave the counter below the real deque population;
	// recompute before enabling the frame.
	scheduler_reconcile_ready(runtime)

	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"SCHED frame roots enqueued: ready=%d remaining=%d\n",
			sync.atomic_load(&runtime.ready_tasks),
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}
	when SCHED_TRACE_VERBOSE {
		for i in 0 ..< len(runtime.deques) {
			fmt.printf(
				"SCHED deque[%d]: top=%d bottom=%d\n",
				i,
				sync.atomic_load(&runtime.deques[i].top),
				sync.atomic_load(&runtime.deques[i].bottom),
			)
		}
	}

	sync.atomic_store(&runtime.frame_active, 1)
	scheduler_wake_workers(runtime, true)
}

scheduler_run_main_worker :: proc(runtime: ^Scheduler_Runtime) {
	when SCHED_TRACE_VERBOSE {
		fmt.printf(
			"SCHED main worker entering loop: ready=%d remaining=%d\n",
			sync.atomic_load(&runtime.ready_tasks),
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}

	worker_execute_loop(&runtime.workers[0], true)

	when SCHED_TRACE_VERBOSE {
		fmt.printf(
			"SCHED main worker exited loop: ready=%d remaining=%d\n",
			sync.atomic_load(&runtime.ready_tasks),
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}
}

// Blocks until the current frame is drained. Workers bump frame_gen via
// node_complete; the main thread polls it and only falls back to frame_cond
// after a long spin, avoiding a per-frame mutex acquire.
scheduler_wait_frame :: proc(runtime: ^Scheduler_Runtime) {
	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"SCHED wait start: ready=%d remaining=%d\n",
			sync.atomic_load(&runtime.ready_tasks),
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}

	gen_start := sync.atomic_load(&runtime.frame_gen)

	spins: int = 0
	for runtime.running {
		scheduler_drain_external_ready(runtime, 0)
		gen_now := sync.atomic_load(&runtime.frame_gen)
		if gen_now != gen_start {
			break
		}
		if sync.atomic_load(&runtime.inflight_exec) == 0 &&
		   sync.atomic_load(&runtime.remaining_tasks) == 0 {
			break
		}
		// A node can be READY and counted but absent from every deque (lost
		// enqueue). Node state is authoritative, so claim and run it here
		// rather than waiting on an entry no worker will pop.
		if spins >= 64 && sync.atomic_load(&runtime.inflight_exec) == 0 {
			if idx := scheduler_claim_ready(runtime); idx >= 0 {
				run_claimed_node(idx, runtime, 0)
				continue
			}
		}

		spins += 1
		switch {
		case spins < 64:
			continue
		case spins < 1024:
			thread.yield()
		case:
			// Sleep instead of yielding so the core is free for the workers and
			// the driver; the timeout keeps a missed broadcast from stalling.
			sync.mutex_lock(&runtime.frame_mutex)
			if sync.atomic_load(&runtime.frame_gen) == gen_start {
				_ = sync.cond_wait_with_timeout(
					&runtime.frame_cond,
					&runtime.frame_mutex,
					1 * time.Millisecond,
				)
			}
			sync.mutex_unlock(&runtime.frame_mutex)
		}
	}

	sync.atomic_store(&runtime.frame_active, 0)

	// Let any in-flight run_claimed_node unwind before the caller reuses state.
	for sync.atomic_load(&runtime.inflight_exec) > 0 && runtime.running {
		thread.yield()
	}

	when SCHED_TRACE_SUMMARY {fmt.println("SCHED wait complete")}
}
