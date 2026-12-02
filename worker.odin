// Engine/src/Modules/BF_DAG/worker.odin
//
// Worker_Context and the worker-thread main loop: pop from the owned deque
// (LIFO), steal from peers, park on frame_active == 0 when there is no work.
package BF_DAG

import "core:fmt"
import "core:mem"
import "core:sync"
import "core:thread"
import "core:time"

Worker_Context :: struct {
	id:           int,
	steal_cursor: int,
	runtime:      ^Scheduler_Runtime,
	local_queue:  ^Work_Deque,
	allocator:    mem.Allocator,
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

	worker_execute_loop(worker, false)
}

worker_try_execute_one :: proc(worker: ^Worker_Context) -> bool {
	scheduler_drain_external_ready(worker.runtime, worker.id)
	idx, ok := deque_pop(worker.local_queue)
	if !ok do idx = worker_steal_node(worker)
	if idx < 0 do return false
	return execute_node(idx, worker.runtime, worker.id)
}

// WORKER_PARK_WAIT is a latency backstop: a push always signals the condition,
// so the timeout only exists so a lost signal can never stall a frame.
WORKER_PARK_WAIT :: 1 * time.Millisecond

// worker_park takes an idle worker off the CPU until work is enqueued. Spinning
// with thread.yield() burned a full core per idle worker and starved the main
// thread and the Vulkan driver's submission thread.
worker_park :: proc(worker: ^Worker_Context) {
	runtime := worker.runtime
	sync.mutex_lock(&runtime.wake_mutex)
	_ = sync.cond_wait_with_timeout(&runtime.wake_cond, &runtime.wake_mutex, WORKER_PARK_WAIT)
	sync.mutex_unlock(&runtime.wake_mutex)
}

worker_execute_loop :: proc(worker: ^Worker_Context, main_thread: bool) {
	runtime := worker.runtime

	for {
		if !runtime.running do return

		if main_thread && sync.atomic_load(&runtime.remaining_tasks) == 0 do return

		if !main_thread && sync.atomic_load(&runtime.frame_active) == 0 {
			worker_park(worker)
			continue
		}

		// The frame budget is a main-thread diagnostic; only worker 0 writes
		// its non-atomic fields.
		if main_thread {
			now_ns := frame_budget_update(runtime)

			when SCHED_TRACE_WARN {
				ready_now := sync.atomic_load(&runtime.ready_tasks)
				remaining_now := sync.atomic_load(&runtime.remaining_tasks)
				// A single ready node is the normal tail of a slow frame. Only
				// report when the pool is saturated and the frame is well over
				// budget, rate-limited so a GPU-bound frame cannot log every
				// frame.
				if ready_now > i32(runtime.worker_count) &&
				   remaining_now > 0 &&
				   runtime.frame_budget.remaining_ms < -1.0 &&
				   frame_budget_warn_allowed(runtime, now_ns) {
					fmt.printf(
						"SCHED WARN worker[%d] frame budget exhausted with backlog: remaining=%.3f ready=%d remaining_tasks=%d\n",
						worker.id,
						runtime.frame_budget.remaining_ms,
						ready_now,
						remaining_now,
					)
				}
			}
		}

		if worker_try_execute_one(worker) do continue

		if main_thread {
			remaining_now := sync.atomic_load(&runtime.remaining_tasks)
			ready_now := sync.atomic_load(&runtime.ready_tasks)

			if remaining_now > 0 && ready_now == 0 {
				// Work is still outstanding but nothing is ready. Do not
				// manufacture completion; leave the frame to
				// scheduler_wait_frame / diagnostics.
				return
			}
			if ready_now > 0 {
				// A node can be READY and counted while its deque entry was
				// lost (concurrent enqueue/steal/reset).
				if idx := scheduler_claim_ready(runtime); idx >= 0 {
					run_claimed_node(idx, runtime, worker.id)
					continue
				}
				// Nothing claimable: the counter is stale. Recompute it from
				// the deques so it cannot keep the main worker spinning.
				if scheduler_reconcile_ready(runtime) <= 0 &&
				   sync.atomic_load(&runtime.inflight_exec) == 0 {
					return
				}
			}
			thread.yield()
			continue
		}

		worker_park(worker)
	}
}

// Workers that find nothing locally steal from a rotating victim, so a hot
// producer does not become every thief's first target.
worker_steal_node :: proc(worker: ^Worker_Context) -> int {
	count := worker.runtime.worker_count
	if count <= 1 do return -1
	start := worker.steal_cursor % count
	for offset in 1 ..< count {
		victim := (start + offset) % count
		if victim == worker.id do continue
		node, ok := deque_steal(&worker.runtime.deques[victim])
		if ok {
			worker.steal_cursor = (victim + 1) % count
			return node
		}
	}
	worker.steal_cursor = (start + 1) % count
	return -1
}
