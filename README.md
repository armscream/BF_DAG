# BF_DAG v0.0.2

**A Directed Acyclic Graph (DAG) for Bifrost Engine.**

## Installation

- To install BF_DAG, simply clone the repository into your project's `modules` directory.
- In your project's directory, run ./rune manifest to generate a manifest file for this module, if you don't have one already.
- Add the following to your project's manifest file <project.toml> in the modules section:
[[modules]]
name = "BF_DAG"
enabled = true
required = true
version = { major = 0, minor = 0, patch = 2 }
- Run ./rune run <DEBUG/RELEASE/EDITOR>

## Current State

- Fully lock-free and parallel; pulls systems from Core's SDK registry and runs
  them as a compiled per-frame DAG.
- **One release build for every host.** Nothing is compiled with
  `-microarch:native`; CPU topology and instruction sets are detected at module
  registration and drive the worker plan, affinity and SIMD path selection:
  - physical / logical core counts, SMT and hybrid (P/E) classification,
  - per-core NUMA node, core id and efficiency class,
  - ISA detection (SSE2, AVX2, AVX-512, NEON) via `core:sys/info`, with OS
    topology from Windows CPU sets, Linux `sched_getaffinity`, and a
    Darwin/BSD fallback.
- Worker pool defaults to `physical_cores - 1` (one core reserved for the engine
  and GPU driver) and is capped to the graph's `max_width`.
- **Worker affinity + NUMA-aware stealing:** workers 1..N are pinned to distinct
  physical cores, preferring the performance class on hybrid CPUs and
  round-robining across NUMA nodes. Worker 0 (the main thread) is left unpinned.
  Stealing visits same-NUMA-node workers first.
- **Frame-epoch idle barrier:** `wait()` blocks until every worker has published
  the current frame epoch, which makes the lock-free deque reset in
  `begin_frame()` sound and replaces the old lost-enqueue recovery paths.
- **Virtual stage barriers:** one barrier node per non-empty system stage keeps
  ordering with O(N) edges instead of the former O(N²) all-pairs fan-out.
- **Cheap wakeups:** batched releases sorted by criticality into a single
  enqueue burst, a `parked_workers` fast path that skips the condvar when nobody
  is asleep, and an atomic-pending + batch-drain fast path for external nodes.
- **Critical-cost scheduling:** each node is ranked by its critical-path cost and
  dependents are popped most-critical-first. Per-node cost is profiled at
  runtime with an EWMA and re-ranked between frames (every 120 frames).
- Explicit acquire/release memory orders and cache-line padding on the
  contended counters, deques and parallel-for slots.
- SIMD access-mask intersection for same-stage hazard detection.
- `parallel_for` service API for data-parallel loops inside a system.
- Headless filtering: the `HEADLESS`/`HEADLESS_LINUX` profiles do not build the
  `BF_GPU`, `BF_UI` or `BF_Editor` DLLs and disable them in the copied
  `project.toml`. Systems flagged `Core.System_Flag.GPU` (for example
  `BF_GPU.SceneExtract.*`, `Render_Upload`, `Render_Submit`, `FramePresent`) are
  also dropped from the DAG in a `BF_HEADLESS` build, so no resource upload or
  GPU work reaches the scheduler on the server.
- Runtime toggles (compile-time defaults, overridable per build):
  `BF_DAG_PIN_WORKERS`, `BF_DAG_NUMA_AWARE`, `BF_DAG_PROFILE_COSTS`.

## License

- Just as all Core Modules, this module inherets Bifrost Engine's licensing agreement.

## Tests

`odin test Engine/src/Modules/BF_DAG` runs the deterministic scheduler suite in
`scheduler_test.odin`. The file is marked `#+test`, so it is compiled only by
`odin test` and never linked into the shipped DLL. Odin's runner uses several
threads by default, so the tests serialize on a mutex and each owns a fresh
runtime (torn down before the next). Coverage:

1. plain DAG dependency ordering,
2. two independent systems executing concurrently (rendezvous with timeout),
3. external signal before frame, external signal during frame, and wait
   attached between frames,
4. multiple DAG dependencies plus an external dependency,
5. duplicate external wait (idempotent, single dependency),
6. stale/destroyed external handle, including cancel-on-destroy mid-frame,
7. single-worker external signal,
8. multi-worker external signal raised from inside a system.
