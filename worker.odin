// Engine/src/Modules/BF_DAG/worker.odin
//
// Worker_Context and the worker-thread main loop: pop from the owned deque
// (LIFO), steal from peers, park on frame_active == 0 when there is no work.
package BF_DAG

import "core:fmt"
import "core:mem"
import "core:sync"
import "core:time"

Worker_Context :: struct {
	id:           int,
	steal_cursor: int,
	runtime:      ^Scheduler_Runtime,
	local_queue:  ^Work_Deque,
	allocator:    mem.Allocator,
	// Filled by scheduler_start_workers from the detected topology.
	cpu_node:     CPU_Node,
	has_cpu_node: bool,
	numa_node:    int,
}

worker_thread_main :: proc(worker: ^Worker_Context) {
	when SCHED_TRACE_VERBOSE {
		fmt.printf(
			"SCHED worker[%d] thread started: runtime=%p local_queue=%p\n",
			worker.id,
			worker.runtime,
			worker.local_queue,
		)
	}

	// Bind the thread allocator so allocations made inside system callbacks are
	// freed by the same allocator on the main thread; otherwise the tracking
	// allocator reports a Bad free.
	context.allocator = worker.allocator

	when SCHED_PIN_WORKERS {
		if worker.has_cpu_node {
			_ = cpu_platform_pin_current_thread(worker.cpu_node)
		}
	}

	worker_execute_loop(worker, false)
}

// worker_has_work is the predicate re-checked under wake_mutex before parking.
// It only inspects queues this worker would drain itself; remote work is
// covered by the producer's wake signal.
worker_has_work :: proc(worker: ^Worker_Context) -> bool {
	runtime := worker.runtime
	if sync.atomic_load(&runtime.external_pending) > 0 do return true
	if sync.atomic_load(&runtime.parallel_active) != 0 do return true
	if worker.local_queue != nil && deque_has_work(worker.local_queue) do return true
	return false
}

// worker_run_parallel_help joins any published parallel-for request. The
// increment/check pair makes a helper that races the caller's teardown bail out
// instead of touching a retired slot.
worker_run_parallel_help :: proc(worker: ^Worker_Context) -> bool {
	runtime := worker.runtime
	if sync.atomic_load_explicit(&runtime.parallel_active, .Acquire) == 0 do return false

	for i in 0 ..< PARALLEL_FOR_SLOTS {
		slot := &runtime.parallel_slots[i]
		if sync.atomic_load_explicit(&slot.active, .Acquire) != 2 do continue
		if sync.atomic_load_explicit(&slot.next, .Relaxed) >= slot.end do continue

		sync.atomic_add_explicit(&slot.inside, 1, .Acq_Rel)
		if sync.atomic_load_explicit(&slot.active, .Acquire) != 2 {
			sync.atomic_sub_explicit(&slot.inside, 1, .Acq_Rel)
			continue
		}
		ran := parallel_for_run_chunks(slot, worker.id)
		sync.atomic_sub_explicit(&slot.inside, 1, .Acq_Rel)
		if ran do return true
	}
	return false
}

worker_try_execute_one :: proc(worker: ^Worker_Context) -> bool {
	if worker_run_parallel_help(worker) do return true
	scheduler_drain_external_ready(worker.runtime, worker.id)
	idx, ok := deque_pop(worker.local_queue)
	if !ok do idx = worker_steal_node(worker)
	if idx < 0 do return false
	return execute_node(idx, worker.runtime, worker.id)
}

// WORKER_PARK_WAIT is a latency backstop: a push always signals the condition,
// so the timeout only exists so a lost signal can never stall a frame.
WORKER_PARK_WAIT :: 1 * time.Millisecond

// worker_has_stealable_work reports whether any other worker's deque holds
// work. It only reads counters; execution still happens in
// worker_try_execute_one, outside wake_mutex.
worker_has_stealable_work :: proc(worker: ^Worker_Context) -> bool {
	count := worker.runtime.worker_count
	if count <= 1 do return false
	for i in 0 ..< count {
		if i == worker.id do continue
		if deque_has_work(&worker.runtime.deques[i]) do return true
	}
	return false
}

// worker_park spins briefly, then blocks on the wake condition. Spinning cuts
// the cross-worker wake latency; blocking stops idle workers from burning a
// full core and starving the main thread and the Vulkan submission thread.
worker_park :: proc(worker: ^Worker_Context) {
	runtime := worker.runtime

	for _ in 0 ..< WORKER_SPIN_ITERS {
		// Never touch a deque while the frame is inactive: begin_frame resets
		// them without a lock, and the idle-epoch barrier only guarantees that
		// workers which observed frame_active == 0 have stopped.
		if sync.atomic_load(&runtime.frame_active) == 0 do break
		if worker_try_execute_one(worker) do return
		sync.cpu_relax()
	}

	sync.mutex_lock(&runtime.wake_mutex)
	sync.atomic_add(&runtime.parked_workers, 1)
	// While the frame is inactive the only correct action is to park: a deque
	// entry visible now belongs to a frame boundary begin_frame is resetting.
	// If the frame is active and work exists, go run it instead of sleeping.
	// The stealable check is what prevents a missed broadcast when a producer
	// pushed onto a different worker's deque.
	if sync.atomic_load(&runtime.frame_active) != 0 &&
	   (worker_has_work(worker) || worker_has_stealable_work(worker)) {
		sync.atomic_sub(&runtime.parked_workers, 1)
		sync.mutex_unlock(&runtime.wake_mutex)
		return
	}

	// Publish idleness before blocking. wait_frame's barrier only lets the next
	// begin_frame reset shared state once every worker has done this.
	if worker.id >= 0 && worker.id < len(runtime.idle_epoch) {
		sync.atomic_store_explicit(
			&runtime.idle_epoch[worker.id].epoch,
			sync.atomic_load_explicit(&runtime.frame_epoch, .Acquire),
			.Release,
		)
	}

	_ = sync.cond_wait_with_timeout(&runtime.wake_cond, &runtime.wake_mutex, WORKER_PARK_WAIT)
	sync.atomic_sub(&runtime.parked_workers, 1)
	sync.mutex_unlock(&runtime.wake_mutex)
}

worker_execute_loop :: proc(worker: ^Worker_Context, main_thread: bool) {
	runtime := worker.runtime

	for {
		if sync.atomic_load_explicit(&runtime.running, .Acquire) == 0 do return

		if main_thread && sync.atomic_load_explicit(&runtime.remaining_tasks, .Acquire) == 0 do return

		if sync.atomic_load_explicit(&runtime.frame_active, .Acquire) == 0 {
			if main_thread do return
			worker_park(worker)
			continue
		}

		// The frame budget is a main-thread diagnostic; only worker 0 writes
		// its non-atomic fields. Sampling every 256 iterations keeps
		// QueryPerformanceCounter out of the hot loop.
		if main_thread {
			runtime.budget_tick += 1
			if runtime.budget_tick & 0xFF == 0 {
				now_ns := frame_budget_update(runtime)
				when SCHED_TRACE_WARN {
					remaining_now := sync.atomic_load_explicit(&runtime.remaining_tasks, .Relaxed)
					if runtime.frame_budget.remaining_ms < -1.0 &&
					   remaining_now > 0 &&
					   frame_budget_warn_allowed(runtime, now_ns) {
						fmt.printf(
							"SCHED WARN worker[%d] frame budget exhausted: remaining=%.3f remaining_tasks=%d inflight=%d parked=%d\n",
							worker.id,
							runtime.frame_budget.remaining_ms,
							remaining_now,
							sync.atomic_load(&runtime.inflight_exec),
							sync.atomic_load(&runtime.parked_workers),
						)
					}
				}
			}
		}

		if worker_try_execute_one(worker) do continue

		if main_thread {
			// No work is locally available. Return to the engine driver; the
			// frame barrier in scheduler_wait_frame blocks until the remaining
			// workers drain the graph.
			return
		}

		worker_park(worker)
	}
}

// Workers that find nothing locally steal from a rotating victim. On a NUMA
// machine the first pass only visits workers on the same node, keeping stolen
// tasks (and their data) local.
worker_steal_node :: proc(worker: ^Worker_Context) -> int {
	count := worker.runtime.worker_count
	if count <= 1 do return -1

	start := worker.steal_cursor % count
	passes := 1
	when SCHED_NUMA_AWARE {
		if worker.runtime.cpu.numa_nodes > 1 do passes = 2
	}

	for pass in 0 ..< passes {
		for offset in 1 ..< count {
			victim := (start + offset) % count
			if victim == worker.id do continue
			if pass == 0 && worker.runtime.cpu.numa_nodes > 1 {
				if worker.runtime.workers[victim].numa_node != worker.numa_node do continue
			}
			node, ok := deque_steal(&worker.runtime.deques[victim])
			if ok {
				worker.steal_cursor = (victim + 1) % count
				return node
			}
		}
	}

	worker.steal_cursor = (start + 1) % count
	return -1
}
