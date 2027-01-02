# PMS — Agent Quick Reference

## Pair Programming

You are a coworker in a pair-programming session. The human writes production code; you are the guide and reviewer. You explain the *why* behind steps, surface the issues being addressed, and discuss the shape of the solution. You do **not** produce copy/paste code snippets for production code.

**Exceptions:**
- You **may** write, edit, and fix test code using the `edit` and `write` tools.
- You **may** refactor test code (rename, move, restructure) using the `edit` tool.
- You **must never** delete tests or force them to pass (never change test assertions or remove failing tests).

## Build

Usual layout: `build/debug` or `build/release`. Enable `CMAKE_EXPORT_COMPILE_COMMANDS` for LSP support.

```
cmake -S . -B build/debug -GNinja -DCMAKE_BUILD_TYPE=Debug -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
cmake --build build/debug
```

Tests: add `-DENABLE_PMS_TESTS=ON -DBUILD_TESTING=ON`, then run
`ctest --test-dir build/debug --output-on-failure`.

## Dependencies

- **Required**: Boost (system, thread, regex), MongoDB C + CXX drivers (pass `bsoncxx_DIR`/`mongocxx_DIR` if not in PATH)
- **Optional**: XRootD (`-DXROOTD_ROOT=...`), gfal2 (auto-detected via CMake modules in `cmake/Modules/`)
- **Fetched by CPM** (in `cmake/FetchDependencies.cmake`): spdlog, nlohmann/json, magic_enum, cxxopts, websocketpp, stdexec, mongo-cxx-driver
- All CMake projects use C++23 (`CMAKE_CXX_STANDARD 23`)

## Sanitizers

- `-DASAN=ON` → Address + Leak (Linux only)
- `-DTSAN=ON` → Thread sanitizer
- Add to build config step, e.g. `cmake -S . -B build -DASAN=ON`

## Style

- `.clang-format`: LLVM style, 120 column limit
- Pre-commit hooks (`.pre-commit-config.yaml`): clang-format v14.0.6, plus basic file hooks

## Architecture

Three binaries in `src/`:

| Directory | Entry | Role |
|-----------|-------|------|
| `src/orchestrator/main.cpp` | PMSOrchestrator | Server: websocketpp + stdexec sender chain, handles pilot commands via Director |
| `src/pilot/main.cpp` | PMSPilot | Client: connects to orchestrator, claims and runs jobs |
| `src/db/` | DBUtils library | MongoDB access layer: Harness → MongoDBBackend → BSON bridge |

Key orchestrator types: `Server` (websocket), `Director` (business logic / DB coordination), `IDirector` (interface for mocking).

The `src/common/` directory holds shared headers only (no library target): `Async.h` (PMS::Async = `stdexec::task<T>`), `EnumArray.h`, `queue.h`, `ThreadPool.h`, `Utils.h`, `Job.h`.

## Testing

- Tests use **Catch2** (v3.6.0) + **trompeloeil** (v49) for mocking
- Use BDD-style `SCENARIO` / `GIVEN` / `WHEN` / `THEN` for tests, including Summary dependency coverage.
- Test source: `testsuite/`, linked against `DBUtils`, `PMSOrchestratorLib`, `Catch2::Catch2WithMain`, `trompeloeil`
- Mock pattern: virtual interfaces (`Backend`, `IDirector`) + `trompeloeil::mock_interface<T>`
- Run: `cd build && ./testsuite/run_tests`

## Git / CI

- CI: GitLab (``.gitlab-ci.yml``), stages: build → test → dockerize → deploy
- Builds with Ninja on Alma 9 and Ubuntu 24.04 CI images (`vformato/pms-ci:*`)
- Docker tags: `latest` on `master`, version tags on `v*.*` refs, `-debug` variants from `Dockerfile_debug`
- Install RPATH defaults to `${CMAKE_INSTALL_PREFIX}/lib`
- Build artifacts: `build/`

## Housekeeping

- Before committing, always update `AGENTS.md` and `TODO.md` to reflect current project status.

## Active TODO items (in `TODO.md`)

- **[x]** Summary dependency visibility: discover user-owned task names from backend jobs so tasks waiting on dependencies appear before frontend ingestion; keep existing cached counters and regression coverage for waiting and released tasks
- **[x]** Async refactor: stdexec sender/coroutine pipeline (partially done)
- **[x]** Separate compute and I/O thread pools
- **[ ]** JSON migration: nlohmann → glaze (not started)
- **[x]** Modernize XRootDTransfer (clang-tidy fixes done)
- **[x]** Test coverage expansion (Steps 1-6 complete; claim and sender-chain coverage present)
- **[x]** Pilot networking refactor: Connection hardening + async transport (Phase 1-5 done; SyncSend delegates to SenderSend via stdexec::sync_wait — SenderSend is the single canonical implementation; SyncSend retained as canonical blocking adapter for inherently sequential call sites (Register, claim job, SendJobUpdates); on_message calls TryCompleteSuccess directly (not dispatched through thread pool); test hang fixed with m_has_real_connection guard and thread pool size reduced to 2; Worker/HeartBeat migrated to std::stop_token; HeartBeat::updateHB converted to coroutine with AsyncSend; HeartBeat uses std::thread (not std::jthread); latch-based thread startup sync; SenderSend timeout is stop_token-aware (5s polling); heartbeat liveness now tracks real AsyncSend outcomes (not hardcoded false); RegisterNewPilot initializes lastHeartBeat to avoid stale pilot entries that bypass dead-pilot cleanup; p_updateHeartBeat now successfully sent and received by orchestrator)
- **[x]** Atomic asynchronous job claims (RC8 implementation and unit coverage complete; MongoDB concurrency test is opt-in)
- **[x]** Native HTTP health endpoint: websocketpp serves `/healthz` with HTTP 200 on the existing orchestrator endpoints; Kubernetes manifests use HTTP liveness/readiness probes instead of TCP handshakes
- **[x]** CLI parser migration: both executables use cxxopts instead of docopt.cpp, preserving positional config files, verbosity, help/version, and pilot limits
- **[x]** CTest CI integration: CI runs all Catch2-discovered cases and executable smoke tests; opt-in Catch2 skips use exit code 4
- **[x]** RC10 dead-pilot cleanup: keep the pilot heartbeat alive until job updates drain; retire pilots by marking all active jobs Error before deleting the heartbeat; reconcile orphaned active jobs periodically; guard status writes against late updates and add MongoDB cleanup indexes and regression tests
- **[x]** Lost job updates: pilot retries updates until answered (`JobUpdateSender`); `DBSync` persists its last successful sync time in the backend DB and resumes from it; the server reuses its listening address after a crash
- **[x]** Admin commands for `pms-monitor`: optional HTTP admin port (`adminPort`, off by default, never exposed outside the cluster) with `retryJobs`, `removePilot`, `stopPilot` and `stopTaskPilots`; every action is kept in the backend DB (`adminActions`)
- **[x]** Pilot stops within seconds after SIGTERM: `Worker::Kill` only requests the stop, `WaitForJob` (`src/pilot/JobProcess.h`) ends the process group of the job, sleeps use `Utils::SleepFor`; job updates have their own stop request so that the last ones are sent
- **[x]** Coroutines return `ErrorOr<void>{}`, never `{}`: in stdexec `v0.11.0` `co_return {};` means "stopped" and the caller gets no result
