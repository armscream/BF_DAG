#+test
// Engine/src/Modules/BF_DAG/scheduler_test.odin
//
// Deterministic scheduler tests. Odin's test runner executes @(test) procs on
// multiple threads by default, but the DAG callback ABI carries no user pointer
// (a system only receives Scheduler_System_Context), so per-test state has to
// live in package globals. A single serialization mutex keeps tests from
// stomping on each other while still letting each test drive its own pool.
//
// Each test owns a fresh runtime and tears it down before returning;
// scheduler_destroy gives workers a grace period to exit so a terminated thread
// cannot poison the next instance.
package BF_DAG

import "../../Core"
import hm "core:container/handle_map"
import "core:sync"
import "core:testing"
import "core:time"

// The `#+test` file tag keeps this suite out of production builds: the file is
// only compiled by `odin test` (Command_test), so its imports and @(test)
// procedures never reach the shipped DLL.
TEST_SYSTEM_MAX :: 8
TEST_ORDER_MAX :: 32

Test_State :: struct {
	mu:          sync.Mutex,
	order:       [TEST_ORDER_MAX]i32,
	order_count: i32,
	counts:      [TEST_SYSTEM_MAX]i32,
	arrived:     i32,
	rendezvous:  i32,
	timed_out:   i32,
}

g_test: Test_State
// Serializes @(test) procs, which the runner may otherwise execute concurrently.
g_test_serial: sync.Mutex
g_signal_runtime: ^Scheduler_Runtime
g_signal_handle: External_Node_Handle

test_reset :: proc() {
	sync.mutex_lock(&g_test.mu)
	g_test.order_count = 0
	sync.mutex_unlock(&g_test.mu)

	for i in 0 ..< TEST_SYSTEM_MAX do sync.atomic_store(&g_test.counts[i], 0)
	sync.atomic_store(&g_test.arrived, 0)
	sync.atomic_store(&g_test.rendezvous, 0)
	sync.atomic_store(&g_test.timed_out, 0)
	g_signal_runtime = nil
	g_signal_handle = {}
}

// test_record counts a system invocation, appends to the shared order log, and
// (when a rendezvous is armed) waits until every expected system has arrived.
// The timeout turns "would have run concurrently" into a clean assertion
// failure instead of a hung test.
test_record :: proc(index: int) {
	sync.atomic_add(&g_test.counts[index], 1)
	sync.mutex_lock(&g_test.mu)
	if g_test.order_count < TEST_ORDER_MAX {
		g_test.order[g_test.order_count] = i32(index)
		g_test.order_count += 1
	}
	sync.mutex_unlock(&g_test.mu)

	needed := sync.atomic_load(&g_test.rendezvous)
	if needed <= 0 do return

	sync.atomic_add(&g_test.arrived, 1)
	start := time.tick_now()
	for sync.atomic_load(&g_test.arrived) < needed {
		if time.tick_since(start) > 2 * time.Second {
			sync.atomic_store(&g_test.timed_out, 1)
			return
		}
		sync.cpu_relax()
		time.sleep(time.Millisecond)
	}
}

sys_0 :: proc(_: rawptr) {test_record(0)}
sys_1 :: proc(_: rawptr) {test_record(1)}
sys_2 :: proc(_: rawptr) {test_record(2)}

// sys_signal records under slot 7 and releases whatever external node the
// current test armed, so the signal originates from inside the DAG (a worker)
// rather than from the test thread.
sys_signal :: proc(_: rawptr) {
	test_record(7)
	if g_signal_runtime != nil && g_signal_handle != {} {
		_ = scheduler_external_signal(g_signal_runtime, g_signal_handle)
	}
}

make_system :: proc(
	id: u32,
	name: string,
	callback: proc(_: rawptr),
	stage := Core.System_Stage.Update,
) -> Core.System_Entry {
	return Core.System_Entry {
		id = Core.System_ID(id),
		name = name,
		callback = callback,
		info = Core.System_Info{stage = stage},
	}
}

test_runtime_init :: proc(
	rt: ^Scheduler_Runtime,
	systems: []Core.System_Entry,
	deps: []Core.System_Dependency,
	worker_count: int,
) {
	// No topology nodes are supplied, so worker pinning is skipped.
	cpu := CPU_Info {
		logical_cores     = worker_count,
		physical_cores    = worker_count,
		numa_nodes        = 1,
		performance_cores = worker_count,
		isa               = .Baseline,
	}
	scheduler_runtime_init(rt, worker_count, cpu, context.allocator)

	registry := System_Registry {
		systems      = systems,
		dependencies = make([dynamic]Core.System_Dependency, 0, len(deps), context.allocator),
	}
	append(&registry.dependencies, ..deps)
	scheduler_compile_frame(rt, &registry)
	delete(registry.dependencies)

	scheduler_start_workers(rt)
}

test_run_frame :: proc(rt: ^Scheduler_Runtime) {
	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(rt, &frame)
	scheduler_run_main_worker(rt)
	scheduler_wait_frame(rt)
}

test_node_index :: proc(rt: ^Scheduler_Runtime, name: string) -> int {
	if rt.active_dag == nil do return -1
	index, found := rt.active_dag.name_index[name]
	if !found do return -1
	return int(index)
}

Wait_Hook_Data :: struct {
	handle: External_Node_Handle,
	node:   int,
}

test_wait_hook :: proc(runtime: rawptr, user: rawptr) {
	data := cast(^Wait_Hook_Data)user
	if data == nil || data.node < 0 do return
	_ = scheduler_external_wait(cast(^Scheduler_Runtime)runtime, data.handle, data.node)
}

// ---------------------------------------------------------------------------
// 1. Plain DAG dependency
// ---------------------------------------------------------------------------

@(test)
test_plain_dag_dependency :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [2]Core.System_Entry {
		make_system(1, "A", sys_0),
		make_system(2, "B", sys_1),
	}
	deps := [1]Core.System_Dependency{{before = 1, after = 2}}

	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], deps[:], 1)
	defer scheduler_destroy(&rt)

	test_run_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
	testing.expect_value(t, g_test.counts[1], i32(1))
	if testing.expect_value(t, g_test.order_count, 2) {
		testing.expect(t, g_test.order[0] == 0, "A runs before B")
		testing.expect(t, g_test.order[1] == 1, "B runs after A")
	}
}

// ---------------------------------------------------------------------------
// 2. Two independent systems execute concurrently
// ---------------------------------------------------------------------------

@(test)
test_independent_systems_run_concurrently :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [2]Core.System_Entry {
		make_system(1, "A", sys_0),
		make_system(2, "B", sys_1),
	}

	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 2)
	defer scheduler_destroy(&rt)

	// Neither system can finish until the other has started.
	sync.atomic_store(&g_test.rendezvous, 2)
	test_run_frame(&rt)

	testing.expect_value(t, sync.atomic_load(&g_test.timed_out), i32(0))
	testing.expect_value(t, g_test.counts[0], i32(1))
	testing.expect_value(t, g_test.counts[1], i32(1))
}

// ---------------------------------------------------------------------------
// 3. External synchronization
// ---------------------------------------------------------------------------

@(test)
test_external_signal_before_frame :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)

	hook := Wait_Hook_Data{handle = handle, node = test_node_index(&rt, "Target")}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	// Signal before the frame exists: the hook's wait sees `signaled` and the
	// node becomes a normal root.
	_ = scheduler_external_signal(&rt, handle)
	test_run_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

@(test)
test_external_signal_during_frame :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)

	hook := Wait_Hook_Data{handle = handle, node = test_node_index(&rt, "Target")}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame) // arms the waiter
	_ = scheduler_external_signal(&rt, handle)
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

@(test)
test_external_wait_before_frame_then_signal :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)
	node_index := test_node_index(&rt, "Target")

	// Wait attached between frames; begin_frame re-arms it.
	testing.expect(t, scheduler_external_wait(&rt, handle, node_index), "wait attaches before frame")

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame)
	_ = scheduler_external_signal(&rt, handle)
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

// ---------------------------------------------------------------------------
// 4. Multiple DAG dependencies plus an external dependency
// ---------------------------------------------------------------------------

@(test)
test_multiple_dependencies_plus_external :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [3]Core.System_Entry {
		make_system(1, "A", sys_0),
		make_system(2, "B", sys_1),
		make_system(3, "C", sys_2),
	}
	deps := [2]Core.System_Dependency{{before = 1, after = 3}, {before = 2, after = 3}}

	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], deps[:], 2)
	defer scheduler_destroy(&rt)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)

	hook := Wait_Hook_Data{handle = handle, node = test_node_index(&rt, "C")}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame)
	_ = scheduler_external_signal(&rt, handle)
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
	testing.expect_value(t, g_test.counts[1], i32(1))
	testing.expect_value(t, g_test.counts[2], i32(1))
	if testing.expect_value(t, g_test.order_count, 3) {
		testing.expect(t, g_test.order[2] == 2, "C runs after both A and B")
	}
}

// ---------------------------------------------------------------------------
// 5. Duplicate external wait
// ---------------------------------------------------------------------------

@(test)
test_duplicate_external_wait :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)
	node_index := test_node_index(&rt, "Target")

	testing.expect(t, scheduler_external_wait(&rt, handle, node_index), "first wait succeeds")
	testing.expect(
		t,
		scheduler_external_wait(&rt, handle, node_index),
		"duplicate wait is an idempotent success",
	)
	// The duplicate must not add a second dependency.
	testing.expect_value(t, sync.atomic_load(&rt.node_runtime[node_index].remaining), i32(1))

	node, ok := hm.get(&rt.external_nodes, handle)
	if testing.expect(t, ok && node != nil, "external node exists") {
		testing.expect_value(t, len(node.waiters), 1)
	}

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame)
	_ = scheduler_external_signal(&rt, handle)
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

// ---------------------------------------------------------------------------
// 6. Stale / destroyed external handle
// ---------------------------------------------------------------------------

@(test)
test_stale_and_destroyed_external_handle :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)
	node_index := test_node_index(&rt, "Target")

	stale := scheduler_external_create(&rt)
	scheduler_external_destroy(&rt, stale)
	testing.expect(t, !scheduler_external_signal(&rt, stale), "signal on destroyed handle fails")
	testing.expect(
		t,
		!scheduler_external_wait(&rt, stale, node_index),
		"wait on destroyed handle fails",
	)

	// Destroying a handle while a waiter is attached must cancel it rather than
	// deadlock the frame.
	live := scheduler_external_create(&rt)
	hook := Wait_Hook_Data{handle = live, node = node_index}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame)
	scheduler_external_destroy(&rt, live)
	testing.expect(t, !scheduler_external_signal(&rt, live), "signal after destroy fails")
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

// ---------------------------------------------------------------------------
// 7. Single-worker external signal
// ---------------------------------------------------------------------------

@(test)
test_single_worker_external_signal :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [1]Core.System_Entry{make_system(1, "Target", sys_0)}
	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 1)
	defer scheduler_destroy(&rt)
	testing.expect_value(t, rt.worker_count, 1)

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)

	hook := Wait_Hook_Data{handle = handle, node = test_node_index(&rt, "Target")}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	frame := Core.Scheduler_Frame{target_frame_ms = 16.6}
	scheduler_begin_frame(&rt, &frame)
	_ = scheduler_external_signal(&rt, handle)
	scheduler_run_main_worker(&rt)
	scheduler_wait_frame(&rt)

	testing.expect_value(t, g_test.counts[0], i32(1))
}

// ---------------------------------------------------------------------------
// 8. Multi-worker external signal (signal raised from inside a system)
// ---------------------------------------------------------------------------

@(test)
test_multi_worker_external_signal :: proc(t: ^testing.T) {
	sync.mutex_lock(&g_test_serial)
	defer sync.mutex_unlock(&g_test_serial)
	test_reset()

	systems := [2]Core.System_Entry {
		make_system(1, "Signaler", sys_signal),
		make_system(2, "Target", sys_0),
	}

	rt: Scheduler_Runtime
	test_runtime_init(&rt, systems[:], nil, 2)
	defer scheduler_destroy(&rt)
	testing.expect(t, rt.worker_count >= 2, "pool has more than one worker")

	handle := scheduler_external_create(&rt)
	defer scheduler_external_destroy(&rt, handle)

	hook := Wait_Hook_Data{handle = handle, node = test_node_index(&rt, "Target")}
	_ = scheduler_register_pre_frame_hook(&rt, test_wait_hook, &hook)

	g_signal_runtime = &rt
	g_signal_handle = handle
	test_run_frame(&rt)

	testing.expect_value(t, g_test.counts[7], i32(1))
	testing.expect_value(t, g_test.counts[0], i32(1))
}
