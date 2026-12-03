// Engine/src/Modules/BF_DAG/dag.odin
package BF_DAG

import "../../Core"
import "core:mem"
import "core:slice"
import "core:time"

Frame_DAG :: struct {
	task_ids:           []Task,
	// Execution pointers, kept separate from Task so run_claimed_node touches
	// one compact array. Barrier nodes hold nil here.
	task_fns:           []Task_Proc,
	dependencies_start: []i32,
	dependencies_count: []i32,
	dependencies_flat:  []i32,
	dependents_start:   []i32,
	dependents_count:   []i32,
	dependents_flat:    []i32,
	topo_order:         []i32,
	depth:              []i32,
	cost_estimate:      []f32,
	critical_cost:      []f32,
	// priority[node] is 0 for the most critical node. wake_dependents pushes
	// dependents in ascending priority so the owner's LIFO pop runs the most
	// critical one first.
	priority:           []u32,
	priority_scratch:   []u32,
	// Nodes with no compiled dependencies. Filled once at compile time so
	// begin_frame does not rescan every node to discover roots.
	roots:              [dynamic]i32,
	name_index:         map[string]i32,
	// Widest level of the compiled graph; caps the worker pool so a narrow
	// DAG does not spawn threads that can never run concurrently.
	max_width:          int,
	generation:         u64,
}

DAG_Edge :: struct {
	before: i32,
	after:  i32,
}

Frame_Budget :: struct {
	max_ms:         f32,
	used_ms:        f32,
	remaining_ms:   f32,
	frame_start_ns: u64,
	// Rate-limits over-budget warnings so a present-bound frame logs at most
	// once per interval.
	warn_last_ns:   u64,
}

FRAME_BUDGET_WARN_INTERVAL_NS :: u64(1_000_000_000)

MAX_SYSTEM_STAGES :: 16
STAGE_BARRIER_NAME :: "[stage barrier]"
COST_REFRESH_FRAMES :: 120

stage_index :: proc(stage: Core.System_Stage) -> int {
	value := int(stage)
	if value < 0 || value >= MAX_SYSTEM_STAGES do return int(Core.System_Stage.Update)
	return value
}

compile_frame_dag :: proc(registry: ^System_Registry, allocator: mem.Allocator) -> Frame_DAG {
	n := len(registry.systems)
	dag: Frame_DAG

	// Bucket systems by stage in CSR form: stage_members[stage_start[s]..].
	stage_counts: [MAX_SYSTEM_STAGES + 1]int
	for sys in registry.systems {
		si := stage_index(sys.info.stage)
		stage_counts[si + 1] += 1
	}
	stage_start: [MAX_SYSTEM_STAGES + 1]int
	for i in 0 ..< MAX_SYSTEM_STAGES {
		stage_start[i + 1] = stage_start[i] + stage_counts[i + 1]
	}
	stage_members := make([]int, n, allocator)
	defer delete(stage_members, allocator)

	cursor := stage_start
	for sys, i in registry.systems {
		si := stage_index(sys.info.stage)
		stage_members[cursor[si]] = i
		cursor[si] += 1
	}

	non_empty: [MAX_SYSTEM_STAGES]int
	non_empty_count := 0
	for si in 0 ..< MAX_SYSTEM_STAGES {
		if stage_start[si + 1] > stage_start[si] {
			non_empty[non_empty_count] = si
			non_empty_count += 1
		}
	}

	// One virtual barrier node per non-empty stage except the last. Systems in
	// stage S+1 depend on barrier(S); barrier(S) depends on every system in S.
	// This keeps the stage ordering with O(N) edges instead of the O(N^2)
	// all-pairs fan-out the old barrier produced.
	barrier_index: [MAX_SYSTEM_STAGES]int
	for i in 0 ..< MAX_SYSTEM_STAGES do barrier_index[i] = -1
	barrier_count := 0
	for k in 0 ..< max(non_empty_count - 1, 0) {
		barrier_index[non_empty[k]] = n + barrier_count
		barrier_count += 1
	}
	total := n + barrier_count

	dag_init(&dag, total, allocator)

	for sys, i in registry.systems {
		dag.task_ids[i] = Task {
			id         = sys.id,
			name       = sys.name,
			read_mask  = sys.info.read_mask,
			write_mask = sys.info.write_mask,
		}
		dag.task_fns[i] = sys.callback
		// Neutral base cost until runtime profiling warms up.
		dag.cost_estimate[i] = 1.0
	}
	for k in 0 ..< barrier_count {
		dag.task_ids[n + k] = Task{name = STAGE_BARRIER_NAME}
		dag.task_fns[n + k] = nil
		dag.cost_estimate[n + k] = 0
	}

	edges: [dynamic]DAG_Edge
	edges = make([dynamic]DAG_Edge, 0, total * 2 + 8, allocator)

	for k in 0 ..< non_empty_count {
		si := non_empty[k]
		start := stage_start[si]
		end := stage_start[si + 1]

		if k > 0 {
			prev_barrier := barrier_index[non_empty[k - 1]]
			for m in start ..< end {
				append(&edges, DAG_Edge{before = i32(prev_barrier), after = i32(stage_members[m])})
			}
		}

		barrier := barrier_index[si]
		if barrier >= 0 {
			for m in start ..< end {
				append(&edges, DAG_Edge{before = i32(stage_members[m]), after = i32(barrier)})
			}
		}
	}

	// Same-stage read/write hazards are already a hazard graph; keep them
	// ordered by registry index so execution stays deterministic.
	for k in 0 ..< non_empty_count {
		si := non_empty[k]
		start := stage_start[si]
		end := stage_start[si + 1]
		for a in start ..< end {
			for b in a + 1 ..< end {
				before := stage_members[a]
				after := stage_members[b]
				if task_conflict(&dag.task_ids[before], &dag.task_ids[after]) {
					append(&edges, DAG_Edge{before = i32(before), after = i32(after)})
				}
			}
		}
	}

	for dep in registry.dependencies {
		before := dag_find_system_index_by_id(registry, dep.before)
		after := dag_find_system_index_by_id(registry, dep.after)
		if before < 0 || after < 0 || before == after do continue
		append(&edges, DAG_Edge{before = i32(before), after = i32(after)})
	}

	// Sort-and-sweep dedup. The previous nested scan was O(E^2) and, with the
	// old all-pairs stage barrier, could reach O(N^4).
	packed := make([]u64, len(edges), allocator)
	defer delete(packed, allocator)
	for edge, i in edges {
		packed[i] = u64(u32(edge.before)) << 32 | u64(u32(edge.after))
	}
	slice.sort(packed)

	unique: [dynamic]DAG_Edge
	unique = make([dynamic]DAG_Edge, 0, len(edges), allocator)
	last: u64
	for value, i in packed {
		if i > 0 && value == last do continue
		last = value
		append(&unique, DAG_Edge {
			before = i32(u32(value >> 32)),
			after  = i32(u32(value & 0xFFFF_FFFF)),
		})
	}
	delete(edges)
	edges = unique

	dag_build_dependency_graph(&dag, edges[:], allocator)
	if !dag_topological_sort(&dag, allocator) {
		panic("[BF_DAG] cycle detected in compile system graph")
	}

	// Cache the root set: begin_frame only needs to seed these, not scan every
	// node. External waiters are layered on after the reset, so begin_frame still
	// checks `remaining` before pushing a root.
	clear(&dag.roots)
	for i in 0 ..< total {
		if dag.dependencies_count[i] == 0 do append(&dag.roots, i32(i))
	}

	dag_compute_depths(&dag)
	dag_compute_critical_cost(&dag)
	dag_compute_priority(&dag)

	for task, i in dag.task_ids {
		if dag.task_fns[i] == nil do continue
		dag.name_index[task.name] = i32(i)
	}

	delete(edges)
	return dag
}

dag_find_system_index_by_id :: proc(registry: ^System_Registry, id: Core.System_ID) -> int {
	for sys, i in registry.systems {
		if sys.id == id do return i
	}
	return -1
}

dag_build_dependency_graph :: proc(dag: ^Frame_DAG, edges: []DAG_Edge, allocator: mem.Allocator) {
	n := len(dag.task_ids)
	for i in 0 ..< n {
		dag.dependencies_count[i] = 0
		dag.dependents_count[i] = 0
	}
	for edge in edges {
		dag.dependencies_count[int(edge.after)] += 1
		dag.dependents_count[int(edge.before)] += 1
	}

	// Prefix sums become the CSR offsets.
	dependency_total, dependent_total: int
	for i in 0 ..< n {
		dag.dependencies_start[i] = i32(dependency_total)
		dependency_total += int(dag.dependencies_count[i])
		dag.dependents_start[i] = i32(dependent_total)
		dependent_total += int(dag.dependents_count[i])
	}

	delete(dag.dependencies_flat, allocator)
	delete(dag.dependents_flat, allocator)
	dag.dependencies_flat = make([]i32, dependency_total, allocator)
	dag.dependents_flat = make([]i32, dependent_total, allocator)
	if n == 0 do return

	// Cursors walk each node's CSR range while filling. Edge before -> after
	// becomes dependencies[after] += before and dependents[before] += after.
	dependency_cursor := make([]i32, n, allocator)
	dependent_cursor := make([]i32, n, allocator)
	copy(dependency_cursor, dag.dependencies_start)
	copy(dependent_cursor, dag.dependents_start)

	for edge in edges {
		before := int(edge.before)
		after := int(edge.after)
		dag.dependencies_flat[int(dependency_cursor[after])] = i32(before)
		dependency_cursor[after] += 1
		dag.dependents_flat[int(dependent_cursor[before])] = i32(after)
		dependent_cursor[before] += 1
	}
	delete(dependency_cursor, allocator)
	delete(dependent_cursor, allocator)
}

// Kahn's algorithm. On a cycle topo_order is freed and left nil, and the proc
// returns false.
dag_topological_sort :: proc(dag: ^Frame_DAG, allocator: mem.Allocator) -> bool {
	n := len(dag.task_ids)

	delete(dag.topo_order, allocator)
	if n == 0 {
		dag.topo_order = make([]i32, 0, allocator)
		return true
	}

	indegree := make([]i32, n, allocator)
	queue := make([dynamic]i32, 0, n, allocator)
	for i in 0 ..< n {
		indegree[i] = dag.dependencies_count[i]
		if indegree[i] == 0 do append(&queue, i32(i))
	}

	dag.topo_order = make([]i32, n, allocator)
	head, topo_count: int
	for head < len(queue) {
		node := int(queue[head])
		head += 1

		dag.topo_order[topo_count] = i32(node)
		topo_count += 1
		start := int(dag.dependents_start[node])
		count := int(dag.dependents_count[node])

		for j in 0 ..< count {
			dependent := int(dag.dependents_flat[start + j])
			indegree[dependent] -= 1
			if indegree[dependent] == 0 do append(&queue, i32(dependent))
		}
	}
	delete(indegree, allocator)
	delete(queue)

	// A graph containing a cycle cannot produce a complete topological order.
	if topo_count != n {
		delete(dag.topo_order, allocator)
		dag.topo_order = nil
		return false
	}
	return true
}

// depth(root) = 0, depth(node) = max(depth(parent) + 1). Also records the
// widest level so the worker pool can be capped to the graph's parallelism.
dag_compute_depths :: proc(dag: ^Frame_DAG) {
	n := len(dag.task_ids)
	for i in 0 ..< n do dag.depth[i] = 0
	for order_index in 0 ..< len(dag.topo_order) {
		node := int(dag.topo_order[order_index])
		start := int(dag.dependents_start[node])
		count := int(dag.dependents_count[node])
		for j in 0 ..< count {
			dependent := int(dag.dependents_flat[start + j])
			next_depth := dag.depth[node] + 1
			if dag.depth[dependent] < next_depth {
				dag.depth[dependent] = next_depth
			}
		}
	}

	max_depth: i32 = 0
	for depth in dag.depth {
		if depth > max_depth do max_depth = depth
	}
	max_width := 0
	for d in 0 ..= int(max_depth) {
		width := 0
		for depth in dag.depth {
			if int(depth) == d do width += 1
		}
		if width > max_width do max_width = width
	}
	dag.max_width = max_width
}

// critical_cost[node] = cost(node) + max(critical_cost[dependent]), computed
// backwards through the topological order.
dag_compute_critical_cost :: proc(dag: ^Frame_DAG) {
	n := len(dag.task_ids)
	for i in 0 ..< n do dag.critical_cost[i] = dag.cost_estimate[i]
	if len(dag.topo_order) == 0 do return
	for order_index := len(dag.topo_order) - 1; order_index >= 0; order_index -= 1 {
		node := int(dag.topo_order[order_index])
		start := int(dag.dependents_start[node])
		count := int(dag.dependents_count[node])
		for j in 0 ..< count {
			dependent := int(dag.dependents_flat[start + j])
			candidate := dag.cost_estimate[node] + dag.critical_cost[dependent]
			if candidate > dag.critical_cost[node] do dag.critical_cost[node] = candidate
		}
	}
}

// dag_compute_priority ranks nodes by critical cost: 0 is the longest path.
// Insertion sort keeps this allocation-free; graphs here are tens to hundreds
// of nodes, and it only runs when the cost model is refreshed.
dag_compute_priority :: proc(dag: ^Frame_DAG) {
	n := len(dag.task_ids)
	if n == 0 do return

	order := dag.priority_scratch
	for i in 0 ..< n do order[i] = u32(i)

	for i in 1 ..< n {
		value := order[i]
		cost := dag.critical_cost[int(value)]
		j := i - 1
		for j >= 0 && dag.critical_cost[int(order[j])] < cost {
			order[j + 1] = order[j]
			j -= 1
		}
		order[j + 1] = value
	}

	for rank in 0 ..< n {
		dag.priority[int(order[rank])] = u32(rank)
	}
}

dag_init :: proc(dag: ^Frame_DAG, n: int, allocator: mem.Allocator) {
	dag.task_ids = make([]Task, n, allocator)
	dag.task_fns = make([]Task_Proc, n, allocator)
	dag.depth = make([]i32, n, allocator)
	dag.cost_estimate = make([]f32, n, allocator)
	dag.critical_cost = make([]f32, n, allocator)
	dag.priority = make([]u32, n, allocator)
	dag.priority_scratch = make([]u32, n, allocator)
	dag.roots = make([dynamic]i32, 0, n, allocator)
	dag.topo_order = make([]i32, 0, allocator)
	dag.dependencies_start = make([]i32, n, allocator)
	dag.dependencies_count = make([]i32, n, allocator)
	dag.dependencies_flat = make([]i32, 0, allocator)
	dag.dependents_start = make([]i32, n, allocator)
	dag.dependents_count = make([]i32, n, allocator)
	dag.dependents_flat = make([]i32, 0, allocator)
	dag.name_index = make(map[string]i32, n, allocator)
}

dag_clear :: proc(dag: ^Frame_DAG, allocator: mem.Allocator) {
	delete(dag.task_ids, allocator)
	delete(dag.task_fns, allocator)
	delete(dag.dependencies_start, allocator)
	delete(dag.dependencies_count, allocator)
	delete(dag.dependencies_flat, allocator)
	delete(dag.dependents_start, allocator)
	delete(dag.dependents_count, allocator)
	delete(dag.dependents_flat, allocator)
	delete(dag.topo_order, allocator)
	delete(dag.depth, allocator)
	delete(dag.cost_estimate, allocator)
	delete(dag.critical_cost, allocator)
	delete(dag.priority, allocator)
	delete(dag.priority_scratch, allocator)
	delete(dag.roots)
	if dag.name_index != nil do delete(dag.name_index)
	dag^ = Frame_DAG{}
}

// Steady clock: time.now() is wall-clock and can move backwards, which would
// underflow the budget math below into a bogus overrun.
get_time_ns :: proc() -> u64 {
	return u64(time.tick_now()._nsec)
}

frame_budget_begin :: proc(runtime: ^Scheduler_Runtime, max_ms: f32) {
	runtime.frame_budget.max_ms = max_ms
	runtime.frame_budget.used_ms = 0
	runtime.frame_budget.remaining_ms = max_ms
	runtime.frame_budget.frame_start_ns = get_time_ns()
}

frame_budget_update :: proc(runtime: ^Scheduler_Runtime) -> u64 {
	now := get_time_ns()
	elapsed_ms := f32(now - runtime.frame_budget.frame_start_ns) / f32(1_000_000.0)
	runtime.frame_budget.used_ms = elapsed_ms
	runtime.frame_budget.remaining_ms = runtime.frame_budget.max_ms - elapsed_ms
	return now
}

// Only the main worker calls this, so no synchronization is needed.
frame_budget_warn_allowed :: proc(runtime: ^Scheduler_Runtime, now_ns: u64) -> bool {
	last := runtime.frame_budget.warn_last_ns
	if last != 0 && now_ns - last < FRAME_BUDGET_WARN_INTERVAL_NS do return false
	runtime.frame_budget.warn_last_ns = now_ns
	return true
}
