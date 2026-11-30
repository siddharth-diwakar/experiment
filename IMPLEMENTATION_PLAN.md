# Implementation parts

Each part ends at a reviewable commit boundary. The [product specification](specs.md) remains the source of truth for behavior and release gates.

| Part | Deliverable | Completion check |
| --- | --- | --- |
| 1. Approved workload | Versioned `numeric_experiment` contract, isolated container recipe, deterministic outputs, tests | Input and result schemas validate; repeated inputs give identical output; invalid inputs leave no output |
| 2. Durable submissions | FastAPI, PostgreSQL schema and migrations, workload registration, validated and idempotent submission, job reads | Accepted jobs survive an API restart; invalid input creates no job; concurrent key replays return one job |
| 3. First complete run | Authenticated host worker, attempt and result records, one real Docker run, result validation and retrieval | Submit through the API, run a real container, and retrieve its validated result |
| 4. Transactional scheduling | Multiworker claim tests, capacity and compatibility handling, claim retry behavior | Lost claim responses resolve to the same assignment; parallel claims stay within capacity |
| 5. Recovery | Leases, heartbeats, reconciler, bounded retries, stale-attempt rejection | Worker loss creates a replacement attempt or an explicit exhausted failure |
| 6. Result publication | Attempt-scoped uploads, artifact staging, atomic and idempotent result commit | Only one authorized attempt can publish; incomplete output never succeeds |
| 7. Job controls | Cancellation races, manual retry as a new job, clone behavior | Cancel and completion have one stable outcome; old job history stays intact |
| 8. History and retention | Incremental attempt logs, durable events, download and cleanup rules | Recovery preserves old diagnostics; expired files keep metadata |
| 9. Human product | GitHub login, roles, job and worker screens, operator controls | A collaborator can submit and retrieve a run without the command line |
| 10. Pilot readiness | Metrics, backup and restore, runbook, failure campaign, benchmark and pilot notes | All P0 release gates in the specification have recorded evidence |

The first useful team workload will be selected from observing a collaborator's existing task before pilot onboarding. GPU, workflows, and parameter sweeps remain later scope.
