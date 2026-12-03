// Engine/src/Modules/BF_DAG/external.odin
//
// External synchronization nodes (GPU fences, async reads, OS events, asset
// stream completions, ...). Waiters are released from arbitrary threads, so
// they are never pushed onto a worker-owned Chase-Lev deque; they go through
// the external_ready queue instead.
package BF_DAG

import "../../Core"
import hm "core:container/handle_map"
import "core:container/queue"
import "core:sync"

// Re-exported so modules can hold handles without importing handle_map; the
// layout must match Core.External_Node_Handle.
External_Node_Handle :: Core.External_Node_Handle

External_Node :: struct {
	handle:   External_Node_Handle,
	signaled: bool,
	waiters:  [dynamic]int,
}

External_Node_Map :: hm.Dynamic_Handle_Map(External_Node, External_Node_Handle)

scheduler_external_signal :: proc(
	runtime: ^Scheduler_Runtime,
	handle: External_Node_Handle,
) -> bool {
	sync.mutex_lock(&runtime.external_mutex)

	node, ok := hm.get(&runtime.external_nodes, handle)
	if !ok || node == nil {
		sync.mutex_unlock(&runtime.external_mutex)
		return false
	}
	if node.signaled {
		sync.mutex_unlock(&runtime.external_mutex)
		return true
	}
	node.signaled = true
	waiters := node.waiters[:]
	node.waiters = nil
	frame_active := sync.atomic_load(&runtime.frame_active) != 0
	sync.mutex_unlock(&runtime.external_mutex)

	// Signaled between frames: the waiters were never armed into
	// node_runtime.remaining, and the next frame sees an already-signaled node.
	if !frame_active {
		delete(waiters)
		return true
	}
	for node_index in waiters {
		if !node_release_dependency(runtime, node_index) do continue
		external_enqueue_ready(runtime, node_index)
	}
	delete(waiters)
	return true
}

scheduler_external_wait :: proc(
	runtime: ^Scheduler_Runtime,
	handle: External_Node_Handle,
	node_index: int,
) -> bool {
	if node_index < 0 || node_index >= len(runtime.node_runtime) do return false

	sync.mutex_lock(&runtime.external_mutex)
	defer sync.mutex_unlock(&runtime.external_mutex)

	// begin_frame resets every node to NODE_WAITING before arming waiters, so
	// the node state is the authoritative gate. NODE_COMPLETE is also accepted
	// so the API can be called between frames (a renderer re-attaching its
	// persistent GPU-completion wait); the next reset re-establishes it.
	node, ok := hm.get(&runtime.external_nodes, handle)
	if !ok || node == nil do return false

	rt := &runtime.node_runtime[node_index]
	state := sync.atomic_load(&rt.state)
	if state != NODE_WAITING && state != NODE_COMPLETE do return false
	if node.signaled do return true
	// Do not attach the same gate to the same DAG node twice.
	for existing in node.waiters {if existing == node_index do return true}
	append(&node.waiters, node_index)

	sync.atomic_add(&rt.remaining, 1)
	return true
}

scheduler_external_create :: proc(runtime: ^Scheduler_Runtime) -> External_Node_Handle {
	sync.mutex_lock(&runtime.external_mutex)
	defer sync.mutex_unlock(&runtime.external_mutex)

	handle, err := hm.add(&runtime.external_nodes, External_Node{})
	if err != nil {panic("BF_DAG: failed to allocate external node handle")}
	node, ok := hm.get(&runtime.external_nodes, handle)
	if !ok || node == nil do panic("BF_DAG: failed to resolve newly created external node")
	node.handle = handle
	return handle
}

// Clears the signaled flag and any waiters left over from a previous frame's
// setup (arm_external_waiters only re-arms what this frame registered), so the
// node can be waited on again. Idempotent; false only on a stale handle.
scheduler_external_reset :: proc(runtime: ^Scheduler_Runtime, handle: External_Node_Handle) -> bool {
	sync.mutex_lock(&runtime.external_mutex)
	defer sync.mutex_unlock(&runtime.external_mutex)

	node, ok := hm.get(&runtime.external_nodes, handle)
	if !ok || node == nil do return false

	node.signaled = false
	if len(node.waiters) > 0 do clear(&node.waiters)
	return true
}

scheduler_external_destroy :: proc(runtime: ^Scheduler_Runtime, handle: External_Node_Handle) {
	scheduler_external_cancel(runtime, handle)

	sync.mutex_lock(&runtime.external_mutex)
	defer sync.mutex_unlock(&runtime.external_mutex)

	node, ok := hm.get(&runtime.external_nodes, handle)
	if !ok || node == nil do return
	hm.remove(&runtime.external_nodes, handle)
}

// Cancelling releases pending waiters exactly like signalling (the node ends up
// signaled), so the dependent nodes fail-fast instead of deadlocking.
scheduler_external_cancel :: proc(runtime: ^Scheduler_Runtime, handle: External_Node_Handle) -> bool {
	return scheduler_external_signal(runtime, handle)
}

external_enqueue_ready :: proc(runtime: ^Scheduler_Runtime, node_index: int) {
	sync.mutex_lock(&runtime.external_ready_mutex)
	// A signal can race the frame boundary. If the frame is no longer active
	// the waiter belongs to the previous frame and begin_frame is about to
	// reset the queue; drop it instead of leaving a stale entry.
	if sync.atomic_load(&runtime.frame_active) == 0 {
		sync.mutex_unlock(&runtime.external_ready_mutex)
		return
	}

	sync.atomic_add(&runtime.external_pending, 1)
	ok, err := queue.push_back(&runtime.external_ready, node_index)
	sync.mutex_unlock(&runtime.external_ready_mutex)
	if !ok || err != nil {
		sync.atomic_sub(&runtime.external_pending, 1)
		panic("BF_DAG: failed to enqueue external ready node")
	}

	scheduler_wake_workers(runtime, false)
}

// scheduler_drain_external_ready batch-drains the queue: one lock per worker
// attempt instead of one lock per node. The atomic pending flag keeps the
// common (empty) case lock-free.
scheduler_drain_external_ready :: proc(runtime: ^Scheduler_Runtime, worker_id: int) {
	if sync.atomic_load(&runtime.external_pending) <= 0 do return

	batch: [64]int
	count := 0
	sync.mutex_lock(&runtime.external_ready_mutex)
	for count < len(batch) {
		node_index, ok := queue.pop_front_safe(&runtime.external_ready)
		if !ok do break
		batch[count] = node_index
		count += 1
	}
	sync.mutex_unlock(&runtime.external_ready_mutex)

	if count == 0 do return

	for i in 0 ..< count {
		sync.atomic_sub(&runtime.external_pending, 1)
		node_index := batch[i]
		if node_index < 0 || node_index >= len(runtime.node_runtime) do continue
		if sync.atomic_load(&runtime.node_runtime[node_index].state) != NODE_READY do continue
		if !deque_push(&runtime.deques[worker_id], node_index) {
			panic("BF_DAG: failed to inject external-ready node")
		}
	}
	// Products drained on the main thread during wait_frame need a worker to
	// steal them from deque 0.
	scheduler_wake_workers(runtime, count > 1)
}

// scheduler_external_clear_ready drops stale entries at a frame boundary. The
// caller must be the only thread touching the queues (wait_frame's idle
// barrier guarantees that).
scheduler_external_clear_ready :: proc(runtime: ^Scheduler_Runtime) {
	sync.mutex_lock(&runtime.external_ready_mutex)
	for {
		_, ok := queue.pop_front_safe(&runtime.external_ready)
		if !ok do break
	}
	sync.mutex_unlock(&runtime.external_ready_mutex)
	sync.atomic_store(&runtime.external_pending, 0)
}

scheduler_arm_external_waiters :: proc(runtime: ^Scheduler_Runtime) {
	it := hm.iterator_make(&runtime.external_nodes)

	for node, _ in hm.iterate(&it) {
		if node.signaled do continue
		for node_index in node.waiters {
			if node_index < 0 || node_index >= len(runtime.node_runtime) do continue
			sync.atomic_add(&runtime.node_runtime[node_index].remaining, 1)
		}
	}
}
