// Engine/src/Modules/BF_DAG/deque.odin
//
// Chase-Lev work-stealing deque (Le et al., "Correct and Efficient
// Work-Stealing for Weak Memory Models", PPoPP 2013). top/bottom are only ever
// touched through sync.atomic_*; mixing atomic and non-atomic access on a
// shared variable is a data race in Odin.
//
// push/pop are owned by the deque's worker; steal (a CAS on top) runs on remote
// threads. Both counters are wrapped into [0, 2*DEQUE_CAPACITY) by every store
// so an i32 cannot overflow across long sessions.
package BF_DAG

import "core:sync"

Work_Deque :: struct {
	buffer: []int,
	top:    i32,
	bottom: i32,
}

DEQUE_CAPACITY :: 1024

DEQUE_WRAP :: i32(2 * DEQUE_CAPACITY)

deque_wrap :: proc(v: i32) -> i32 {
	if v >= DEQUE_WRAP do return v - DEQUE_WRAP
	if v < 0 do return v + DEQUE_WRAP
	return v
}

deque_index :: proc(i: i32) -> int {
	return int(((i % DEQUE_CAPACITY) + DEQUE_CAPACITY) % DEQUE_CAPACITY)
}

deque_reset :: proc(d: ^Work_Deque) {
	sync.atomic_store(&d.top, 0)
	sync.atomic_store(&d.bottom, 0)
}

deque_push :: proc(d: ^Work_Deque, node_index: int) -> bool {
	b := sync.atomic_load(&d.bottom)
	t := sync.atomic_load(&d.top)

	if b - t >= DEQUE_CAPACITY do return false

	d.buffer[deque_index(b)] = node_index
	// Release ordering pairs with the acquire fence in deque_steal so the
	// buffer write is visible before the new bottom.
	sync.atomic_store(&d.bottom, deque_wrap(b + 1))

	return true
}

deque_pop :: proc(d: ^Work_Deque) -> (int, bool) {
	b := sync.atomic_load(&d.bottom) - 1

	// Tentative bottom; restored below when the queue turns out to be empty.
	sync.atomic_store(&d.bottom, deque_wrap(b))

	t := sync.atomic_load(&d.top)

	if t > b {
		sync.atomic_store(&d.bottom, deque_wrap(b + 1))
		return -1, false
	}

	node := d.buffer[deque_index(b)]

	if t < b do return node, true // More than one element: uncontested pop.

	// Last element: race with steal. Whoever CASes top wins the element;
	// either way the queue is now empty, so bottom is parked at t+1.
	prev := sync.atomic_compare_exchange_strong(&d.top, t, deque_wrap(t + 1))
	sync.atomic_store(&d.bottom, deque_wrap(t + 1))

	if prev != t do return -1, false
	return node, true
}

deque_steal :: proc(d: ^Work_Deque) -> (int, bool) {
	t := sync.atomic_load(&d.top)

	// Acquire fence pairs with push's release store: the node write and the
	// updated bottom must be observable in order.
	sync.atomic_thread_fence(.Acquire)
	b := sync.atomic_load(&d.bottom)

	if t >= b do return -1, false

	node := d.buffer[deque_index(t)]

	prev := sync.atomic_compare_exchange_strong(&d.top, t, deque_wrap(t + 1))
	if prev != t do return -1, false

	return node, true
}
