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
import "core:log"
import "core:mem"
import "core:sync"
import "core:thread"
import "core:time"

scheduler_compile_frame :: proc(runtime: ^Scheduler_Runtime, registry: ^System_Registry) {
	if len(runtime.node_runtime) > 0 {
		delete(runtime.node_runtime)
		runtime.node_runtime = nil
	}
	// Safe on a zero-value DAG: delete handles nil slices and dag_clear
	// guards the name map.
	dag_clear(&runtime.compiled_dag, runtime.allocator)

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

	// Cap the pool to the graph's actual breadth. A serial DAG does not need
	// 31 threads parked on a condition variable.
	if !runtime.workers_started {
		desired := runtime.worker_count
		if runtime.compiled_dag.max_width > 0 do desired = min(desired, runtime.compiled_dag.max_width)
		desired = max(desired, 1)
		desired = min(desired, len(runtime.deques))
		if desired != runtime.worker_count {
			log.infof(
				"[DAG] worker pool capped by DAG breadth: %d -> %d (max_width=%d)",
				runtime.worker_count,
				desired,
				runtime.compiled_dag.max_width,
			)
		}
		runtime.worker_count = desired
	}

	runtime.remaining_tasks = 0
	runtime.inflight_exec = 0
	runtime.external_pending = 0
	runtime.cost_refresh_epoch = 0
	runtime.budget_tick = 0

	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"BF_DAG compiled: tasks=%d (systems=%d) edges=%d max_width=%d\n",
			len(runtime.compiled_dag.task_ids),
			len(registry.systems),
			len(runtime.compiled_dag.dependencies_flat),
			runtime.compiled_dag.max_width,
		)
	}
}

scheduler_runtime_init :: proc(
	runtime: ^Scheduler_Runtime,
	worker_count: int,
	cpu: CPU_Info,
	allocator: mem.Allocator = context.allocator,
) {
	effective_worker_count := worker_count
	when SCHED_FORCE_SINGLE_THREAD {
		effective_worker_count = 1
	}

	runtime.allocator = allocator
	runtime.cpu = cpu
	hm.dynamic_init(&runtime.external_nodes, allocator)
	err := queue.init(&runtime.external_ready, 64, allocator)
	if err != nil {panic("BF_DAG: failed to initialize external-ready queue")}
	runtime.worker_count = effective_worker_count
	sync.atomic_store_explicit(&runtime.running, 1, .Release)

	runtime.workers = make([]Worker_Context, runtime.worker_count, allocator)
	runtime.deques = make([]Work_Deque, runtime.worker_count, allocator)
	runtime.threads = make([]^thread.Thread, runtime.worker_count, allocator)
	runtime.idle_epoch = make([]Idle_Slot, runtime.worker_count, allocator)

	runtime.worker_cpu = nil
	runtime.frame_active = 0
	runtime.frame_epoch = 0
	runtime.frame_gen = 0
	runtime.remaining_tasks = 0
	runtime.inflight_exec = 0
	runtime.external_pending = 0
	runtime.parked_workers = 0
	runtime.workers_started = false
	runtime.parallel_active = 0
	for i in 0 ..< PARALLEL_FOR_SLOTS {
		runtime.parallel_slots[i].active = 0
		runtime.parallel_slots[i].inside = 0
	}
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
			numa_node   = 0,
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
		runtime.workers[i].numa_node = 0
		runtime.workers[i].has_cpu_node = false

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
		runtime.worker_count = 1
		runtime.workers_started = true
		return
	}

	when SCHED_PIN_WORKERS {
		if runtime.worker_count > 1 && len(runtime.cpu.nodes) > 0 {
			if runtime.worker_cpu != nil {
				delete(runtime.worker_cpu, runtime.allocator)
				runtime.worker_cpu = nil
			}
			runtime.worker_cpu = cpu_plan_workers(
				&runtime.cpu,
				runtime.worker_count - 1,
				runtime.allocator,
			)
			if runtime.worker_cpu != nil {
				for i in 1 ..< runtime.worker_count {
					plan_index := i - 1
					if plan_index >= len(runtime.worker_cpu) do break
					node, ok := cpu_find_node(&runtime.cpu, runtime.worker_cpu[plan_index])
					if !ok do continue
					runtime.workers[i].cpu_node = node
					runtime.workers[i].has_cpu_node = true
					runtime.workers[i].numa_node = node.numa_node
				}
				log.infof(
					"[DAG] affinity: pinned %d workers across %d NUMA node(s) (hybrid=%v)",
					len(runtime.worker_cpu),
					runtime.cpu.numa_nodes,
					runtime.cpu.has_hybrid,
				)
			}
		}
	}

	for i in 1 ..< runtime.worker_count {
		runtime.threads[i] = thread.create_and_start_with_poly_data(
			&runtime.workers[i],
			worker_thread_main,
		)
		if runtime.threads[i] == nil do log.errorf("[DAG] failed to start worker %d", i)
	}

	runtime.workers_started = true
}

scheduler_destroy :: proc(runtime: ^Scheduler_Runtime) {
	sync.atomic_store_explicit(&runtime.running, 0, .Release)

	sync.mutex_lock(&runtime.wake_mutex)
	sync.cond_broadcast(&runtime.wake_cond)
	sync.mutex_unlock(&runtime.wake_mutex)

	sync.mutex_lock(&runtime.frame_mutex)
	sync.cond_broadcast(&runtime.frame_cond)
	sync.mutex_unlock(&runtime.frame_mutex)

	if runtime.workers_started {
		// Give workers a moment to observe running == 0 and leave on their own.
		// Terminating one mid-critical-section (for example while it holds
		// wake_mutex) would poison the next scheduler instance in the same
		// process, which matters for tests that repeatedly init/destroy.
		grace_start := time.tick_now()
		for time.tick_since(grace_start) < 100 * time.Millisecond {
			all_done := true
			for i in 1 ..< runtime.worker_count {
				if runtime.threads[i] != nil && !thread.is_done(runtime.threads[i]) {
					all_done = false
					break
				}
			}
			if all_done do break
			time.sleep(time.Millisecond)
		}

		for i in 1 ..< runtime.worker_count {
			if runtime.threads[i] == nil do continue
			if !thread.is_done(runtime.threads[i]) {
				thread.terminate(runtime.threads[i], 0)
			}
			thread.join(runtime.threads[i])
			thread.destroy(runtime.threads[i]) // frees the ^Thread itself
			runtime.threads[i] = nil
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

	delete(runtime.idle_epoch, alloc)
	if runtime.worker_cpu != nil do delete(runtime.worker_cpu, alloc)
	if runtime.cpu.nodes != nil do delete(runtime.cpu.nodes, alloc)

	delete(runtime.deques, alloc)
	delete(runtime.workers, alloc)
	delete(runtime.threads, alloc)

	runtime.active_dag = nil
	runtime.cpu = CPU_Info{}
}

scheduler_begin_frame :: proc(runtime: ^Scheduler_Runtime, frame: ^Core.Scheduler_Frame) {
	dag := runtime.active_dag
	if dag == nil do return

	// Budget for the over-budget warning; 0 keeps the 60 Hz default.
	budget_ms := f32(16.6)
	if frame != nil && frame.target_frame_ms > 0 {
		budget_ms = frame.target_frame_ms
	}
	frame_budget_begin(runtime, budget_ms)
	runtime.active_frame = frame
	runtime.budget_tick = 0

	// The idle barrier in wait_frame guarantees every worker has stopped
	// touching the deques, so the reset below cannot race a late pop/steal.
	scheduler_external_clear_ready(runtime)

	for i in 0 ..< len(runtime.deques) {deque_reset(&runtime.deques[i])}

	for i in 0 ..< len(dag.task_ids) {
		rt := &runtime.node_runtime[i]
		sync.atomic_store_explicit(&rt.remaining, dag.dependencies_count[i], .Relaxed)
		sync.atomic_store_explicit(&rt.state, NODE_WAITING, .Relaxed)
	}
	// External dependencies are layered on top of the compiled DAG. The handle
	// map is mutated by modules from other threads, so arm under external_mutex.
	sync.mutex_lock(&runtime.external_mutex)
	scheduler_arm_external_waiters(runtime)
	sync.mutex_unlock(&runtime.external_mutex)

	// Hooks may call external_wait, which increments node remaining counts.
	scheduler_invoke_pre_frame_hooks(runtime)

	// Refresh the cost model while the pool is quiescent (between frames).
	when SCHED_PROFILE_COSTS {
		runtime.cost_refresh_epoch += 1
		if runtime.cost_refresh_epoch % COST_REFRESH_FRAMES == 0 {
			dag_compute_critical_cost(dag)
			dag_compute_priority(dag)
		}
	}

	sync.atomic_store_explicit(&runtime.remaining_tasks, i32(len(dag.task_ids)), .Release)
	sync.atomic_store_explicit(&runtime.inflight_exec, 0, .Relaxed)

	if len(dag.task_ids) == 0 {
		sync.atomic_add_explicit(&runtime.frame_epoch, 1, .Acq_Rel)
		frame_complete(runtime)
		// Wake workers so they publish the new epoch for the idle barrier.
		scheduler_wake_workers(runtime, true)
		return
	}

	// Roots go on worker 0 (the engine/main thread); other workers steal them.
	// `dag.roots` is compiled once, so this no longer rescans every node. A root
	// with an external waiter armed above still has remaining > 0 and is skipped.
	for node_index in dag.roots {
		i := int(node_index)
		rt := &runtime.node_runtime[i]
		if sync.atomic_load_explicit(&rt.remaining, .Acquire) != 0 do continue
		if sync.atomic_compare_exchange_strong_explicit(
			&rt.state,
			NODE_WAITING,
			NODE_READY,
			.Acq_Rel,
			.Relaxed,
		) != NODE_WAITING {
			continue
		}
		if !deque_push(&runtime.deques[0], i) {
			panic("BF_DAG: failed to enqueue root node")
		}
	}

	sync.atomic_add_explicit(&runtime.frame_epoch, 1, .Acq_Rel)
	sync.atomic_store_explicit(&runtime.frame_active, 1, .Release)
	scheduler_wake_workers(runtime, true)

	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"SCHED begin frame: tasks=%d workers=%d epoch=%d\n",
			len(dag.task_ids),
			runtime.worker_count,
			runtime.frame_epoch,
		)
	}
}

scheduler_run_main_worker :: proc(runtime: ^Scheduler_Runtime) {
	when SCHED_TRACE_VERBOSE {
		fmt.printf(
			"SCHED main worker entering loop: remaining=%d\n",
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}

	worker_execute_loop(&runtime.workers[0], true)

	when SCHED_TRACE_VERBOSE {
		fmt.printf(
			"SCHED main worker exited loop: remaining=%d\n",
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}
}

// Blocks until the current frame is drained and every worker has quiesced.
// frame_gen is bumped by node_complete; polling it keeps the common path off
// the mutex, and the condition variable only sleeps after a bounded spin.
scheduler_wait_frame :: proc(runtime: ^Scheduler_Runtime) {
	when SCHED_TRACE_SUMMARY {
		fmt.printf(
			"SCHED wait start: remaining=%d\n",
			sync.atomic_load(&runtime.remaining_tasks),
		)
	}

	gen_start := sync.atomic_load(&runtime.frame_gen)

	spins: int = 0
	for sync.atomic_load_explicit(&runtime.running, .Acquire) != 0 {
		scheduler_drain_external_ready(runtime, 0)
		if sync.atomic_load(&runtime.frame_gen) != gen_start do break
		if sync.atomic_load(&runtime.remaining_tasks) == 0 &&
		   sync.atomic_load(&runtime.inflight_exec) == 0 {
			break
		}

		// The main thread is a participant too: with a one-worker pool (or when
		// every other worker is parked) external releases land on deque 0 and
		// nothing else will pop them.
		if runtime.workers[0].runtime != nil &&
		   sync.atomic_load(&runtime.remaining_tasks) > 0 &&
		   sync.atomic_load(&runtime.frame_active) != 0 {
			if worker_try_execute_one(&runtime.workers[0]) do continue
		}

		spins += 1
		switch {
		case spins < 64:
			sync.cpu_relax()
		case spins < 512:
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

	sync.atomic_store_explicit(&runtime.frame_active, 0, .Release)

	// Let any in-flight run_claimed_node unwind before the caller reuses state.
	for sync.atomic_load(&runtime.inflight_exec) > 0 &&
	    sync.atomic_load_explicit(&runtime.running, .Acquire) != 0 {
		sync.cpu_relax()
	}

	scheduler_wait_idle_workers(runtime)

	when SCHED_TRACE_SUMMARY {fmt.println("SCHED wait complete")}
}

// scheduler_wait_idle_workers is the frame boundary. Every worker publishes
// the frame epoch immediately before blocking, so waiting for all of them
// proves no thread is between its frame_active check and a deque access. That
// is what makes the lock-free deque reset in begin_frame sound, and it removes
// the old reconcile/claim_ready fallbacks for "lost" enqueues.
scheduler_wait_idle_workers :: proc(runtime: ^Scheduler_Runtime) {
	if !runtime.workers_started do return

	target := sync.atomic_load_explicit(&runtime.frame_epoch, .Acquire)
	start_ns := get_time_ns()

	for i in 1 ..< runtime.worker_count {
		if runtime.threads[i] == nil do continue
		for sync.atomic_load_explicit(&runtime.idle_epoch[i].epoch, .Acquire) != target {
			if sync.atomic_load_explicit(&runtime.running, .Acquire) == 0 do return
			if get_time_ns() - start_ns > 250_000_000 {
				log.warnf("[DAG] worker %d did not quiesce within 250ms", i)
				return
			}
			sync.cpu_relax()
			thread.yield()
		}
	}
}
