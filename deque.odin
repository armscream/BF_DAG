// Engine/src/Modules/BF_DAG/deque.odin
//
// Chase-Lev work-stealing deque (Le et al., "Correct and Efficient
// Work-Stealing for Weak Memory Models", PPoPP 2013). top/bottom are only ever
// touched through sync.atomic_*; mixing atomic and non-atomic access on a
// shared variable is a data race in Odin.
//
// push/pop are owned by the deque's worker; steal (a CAS on top) runs on remote
// threads. top/bottom increase monotonically and are reset to 0 at every frame
// boundary (scheduler_begin_frame resets the deques only after the idle barrier
// proves no worker is touching them), so an i32 cannot overflow: a frame would
// need over 2^31 pushes on one worker. Monotonic counters keep the empty/full
// comparisons (`b > t`, `b - t >= capacity`) exact.
//
// Memory orders follow the paper rather than the default seq-cst: the owner's
// bottom stores are Relaxed/Release, thieves acquire top and bottom, and only
// the last-element CAS is Seq_Cst. On x86 this is nearly free; on ARM64 it
// removes full barriers from every steal.
package BF_DAG

import "core:sync"

// Padded to a cache line: adjacent worker deques would otherwise share lines,
// and every thief CAS on `top` would ping-pong with a neighbour's `bottom`.
Work_Deque :: struct #align(64) {
	buffer: []int,
	top:    i32,
	bottom: i32,
	_pad:   [40]u8,
}

DEQUE_CAPACITY :: 1024

deque_index :: proc(i: i32) -> int {
	return int(((i % DEQUE_CAPACITY) + DEQUE_CAPACITY) % DEQUE_CAPACITY)
}

deque_reset :: proc(d: ^Work_Deque) {
	sync.atomic_store_explicit(&d.top, 0, .Relaxed)
	sync.atomic_store_explicit(&d.bottom, 0, .Relaxed)
}

deque_has_work :: proc(d: ^Work_Deque) -> bool {
	t := sync.atomic_load_explicit(&d.top, .Acquire)
	b := sync.atomic_load_explicit(&d.bottom, .Acquire)
	return b > t
}

deque_push :: proc(d: ^Work_Deque, node_index: int) -> bool {
	b := sync.atomic_load_explicit(&d.bottom, .Relaxed)
	t := sync.atomic_load_explicit(&d.top, .Acquire)

	if b - t >= DEQUE_CAPACITY do return false

	d.buffer[deque_index(b)] = node_index
	// Release pairs with the acquire bottom load in deque_steal so the buffer
	// write is visible before the new bottom.
	sync.atomic_store_explicit(&d.bottom, b + 1, .Release)

	return true
}

deque_pop :: proc(d: ^Work_Deque) -> (int, bool) {
	b := sync.atomic_load_explicit(&d.bottom, .Relaxed) - 1

	// Tentative bottom; restored below when the queue turns out to be empty.
	sync.atomic_store_explicit(&d.bottom, b, .Relaxed)

	t := sync.atomic_load_explicit(&d.top, .Acquire)

	if t > b {
		sync.atomic_store_explicit(&d.bottom, b + 1, .Relaxed)
		return -1, false
	}

	node := d.buffer[deque_index(b)]

	if t < b do return node, true // More than one element: uncontested pop.

	// Last element: race with steal. Whoever CASes top wins the element;
	// either way the queue is now empty, so bottom is parked at t+1.
	prev := sync.atomic_compare_exchange_strong_explicit(
		&d.top,
		t,
		t + 1,
		.Seq_Cst,
		.Seq_Cst,
	)
	sync.atomic_store_explicit(&d.bottom, t + 1, .Relaxed)

	if prev != t do return -1, false
	return node, true
}

deque_steal :: proc(d: ^Work_Deque) -> (int, bool) {
	t := sync.atomic_load_explicit(&d.top, .Acquire)

	// Acquire on top and bottom already orders the buffer read; the explicit
	// fence the seq-cst version needed is gone.
	b := sync.atomic_load_explicit(&d.bottom, .Acquire)

	if t >= b do return -1, false

	node := d.buffer[deque_index(t)]

	prev := sync.atomic_compare_exchange_strong_explicit(
		&d.top,
		t,
		t + 1,
		.Seq_Cst,
		.Seq_Cst,
	)
	if prev != t do return -1, false

	return node, true
}
