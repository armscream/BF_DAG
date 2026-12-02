// Engine/src/Modules/BF_DAG/dag.odin
package BF_DAG

import "../../Core"
import "core:mem"
import "core:time"

Frame_DAG :: struct {
	task_ids:           []Task,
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

compile_frame_dag :: proc(registry: ^System_Registry, allocator: mem.Allocator) -> Frame_DAG {
	n := len(registry.systems)
	dag: Frame_DAG
	dag_init(&dag, n, allocator)
	for i in 0 ..< n {
		sys := &registry.systems[i]
		dag.task_ids[i] = Task {
			id         = sys.id,
			name       = sys.name,
			fn         = sys.callback,
			read_mask  = sys.info.read_mask,
			write_mask = sys.info.write_mask,
		}
		// Neutral base cost until runtime profiling exists.
		dag.cost_estimate[i] = 1.0
	}

	edges: [dynamic]DAG_Edge
	// Stage barrier: every earlier-stage system precedes every later-stage one.
	for after in 0 ..< n {
		after_stage := cast(int)registry.systems[after].info.stage
		for before in 0 ..< n {
			if before == after do continue
			if cast(int)registry.systems[before].info.stage < after_stage {
				append(&edges, DAG_Edge{before = i32(before), after = i32(after)})
			}
		}
	}
	// Same-stage resource conflict, ordered by registry index.
	// TODO: replace with a proper read/write hazard graph to allow more
	// same-stage parallelism.
	for after in 0 ..< n {
		for before in 0 ..< after {
			if registry.systems[before].info.stage != registry.systems[after].info.stage do continue
			if task_conflict(&dag.task_ids[before], &dag.task_ids[after]) {
				append(&edges, DAG_Edge{before = i32(before), after = i32(after)})
			}
		}
	}
	for dep in registry.dependencies {
		before := dag_find_system_index_by_id(registry, dep.before)
		after := dag_find_system_index_by_id(registry, dep.after)
		if before < 0 || after < 0 || before == after do continue
		append(&edges, DAG_Edge{before = i32(before), after = i32(after)})
	}

	// Stage rules and explicit dependencies can describe the same edge; a
	// duplicate would increment the dependency counter twice and deadlock.
	deduplicated: [dynamic]DAG_Edge
	for edge in edges {
		duplicate := false
		for existing in deduplicated {
			if existing == edge {
				duplicate = true
				break
			}
		}
		if !duplicate do append(&deduplicated, edge)
	}
	delete(edges)
	edges = deduplicated

	dag_build_dependency_graph(&dag, edges[:], allocator)
	if !dag_topological_sort(&dag, allocator) {
		panic("[BF_DAG] cycle detected in compile system graph")
	}
	dag_compute_depths(&dag)
	dag_compute_critical_cost(&dag)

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

// depth(root) = 0, depth(node) = max(depth(parent) + 1).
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

dag_init :: proc(dag: ^Frame_DAG, n: int, allocator: mem.Allocator) {
	dag.task_ids = make([]Task, n, allocator)
	dag.depth = make([]i32, n, allocator)
	dag.cost_estimate = make([]f32, n, allocator)
	dag.critical_cost = make([]f32, n, allocator)
	dag.topo_order = make([]i32, 0, allocator)
	dag.dependencies_start = make([]i32, n, allocator)
	dag.dependencies_count = make([]i32, n, allocator)
	dag.dependencies_flat = make([]i32, 0, allocator)
	dag.dependents_start = make([]i32, n, allocator)
	dag.dependents_count = make([]i32, n, allocator)
	dag.dependents_flat = make([]i32, 0, allocator)
}

dag_clear :: proc(dag: ^Frame_DAG, allocator: mem.Allocator) {
	delete(dag.task_ids, allocator)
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
