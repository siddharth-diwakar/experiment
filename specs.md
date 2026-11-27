
Experiment Runner Product Requirements Document
Version: 1.0
Date: November 27, 2026
Owner: Siddharth Diwakar
Status: Proposed implementation specification
Initial release: Private pilot for one engineering team
Planning assumption: One developer, familiar Python and TypeScript stack

Experiment Runner lets a small team submit approved Python experiments, inspect their progress, and retrieve results without keeping a terminal open or manually recovering interrupted runs. The first release runs CPU workloads in Docker and uses PostgreSQL to coordinate workers and preserve execution history.

The central requirement is reliable execution under failure: an accepted job remains visible, failed worker assignments are recovered, and competing attempts cannot publish conflicting results. Computation may repeat after a crash. The system publishes at most one authoritative result for each logical job.

This document combines product requirements with an engineering appendix because the recovery behavior is the main reason to build the project. All adoption and performance numbers below are proposed targets, not achieved results. No software has been implemented or benchmarked as part of writing this PRD.

Contents
Product purpose and positioning
Users and jobs to be done
Goals and success measures
Release scope
Product vocabulary and guarantees
User journeys and interface requirements
Functional requirements
Job lifecycle
Scheduling and concurrency
Leases and failure recovery
Results and artifact publication
Logs and event history
Workload contract
Architecture and technology decisions
Data model
API contracts
Access and execution boundaries
Reliability and performance targets
Observability and operations
Verification and failure scenarios
Milestones and release gates
Pilot and demonstration
Risks and decisions to revisit
Repository handoff
References
1 Product purpose and positioning
Problem
A student engineering team or small research group often runs experiments through ad hoc scripts, individual terminals, and shared machines. When a script fails, someone must determine whether it finished, find its logs, decide whether rerunning it is safe, and keep track of which result belongs to which configuration.

The resulting problems are practical: work disappears when a terminal closes; multiple people compete for a machine; failed runs require manual attention; and results are difficult to reproduce because parameters and code versions were not recorded together.

Product promise
Submit an approved experiment once, leave the page, and return to an understandable outcome: a result, an explicit failure, or a recorded cancellation. The platform tracks attempts and performs bounded automatic recovery when a worker stops responding.

Why this project fits the owner
The project builds on experience with compute orchestration, Python pipelines, API services, idempotent processing, and production debugging. Its new evidence is ownership of a complete execution protocol, a usable interface, a public failure demonstration, and measured behavior under load.

The first workload should also create a path toward running the owner's existing inference benchmarks. That integration follows the reliable CPU execution path rather than becoming a prerequisite for it.

Initial product shape
An internal tool for approximately 3 to 10 trusted collaborators, one workspace, 1 to 4 worker slots, and short approved experiments. A private pilot is the release target. The architecture must allow a worker on another host to communicate through the API, although the reference deployment runs on one Linux host.

2 Users and jobs to be done
User	Situation	Needed outcome
Experiment author	Wants to run a known script with different parameters	Submit a configuration, follow execution, and retrieve a reproducible result
Technical lead	Wants to understand team activity and failures	See queued work, worker health, and why a run retried or failed
Platform operator	Maintains the deployment and approved workloads	Add workers, register versions, inspect recovery, and control resource use
The owner can initially fill the lead and operator roles. At least one collaborator should use the platform without the owner operating it for them before the pilot is considered successful.

Primary user stories
As an experiment author, I can submit a valid configuration and receive a stable job ID.
As an experiment author, I can refresh or close my browser without interrupting the job.
As an experiment author, I can distinguish waiting, execution, automatic retry, failure, and cancellation.
As an experiment author, I can retrieve parameters, workload version, metrics, and output files together.
As a lead, I can see why an interrupted job received another attempt.
As an operator, I can stop a worker and observe recovery without editing the database.
As an operator, I can prevent an old worker from replacing an already accepted result.
Discovery before pilot onboarding
Observe one prospective collaborator running an existing script. Record the command, inputs, typical runtime, current recovery process, and required outputs. Use that task to select the first useful team workload. Do not assume a benchmark demonstration alone proves demand.

3 Goals and success measures
Product goals
Make a predefined experiment runnable without SSH or command-line instructions.
Keep job state and attempt history understandable after failures.
Bound concurrency and resource consumption.
Preserve reproducible input and result metadata.
Produce evidence that the execution protocol behaves correctly under deliberate failures.
Proposed pilot success measures
Measure	Initial target	Evidence
Independent use	At least 3 collaborators each submit 5 jobs	Job records and a short user feedback note
Useful workload	At least one approved workload serves an actual team task	Documented task and a collaborator's completed run
Usability	A new collaborator submits and finds a result within 5 minutes	Observed onboarding session
Recovery	Eligible jobs receive a replacement attempt after worker loss without database repair	Failure campaign and event histories
Correctness	Zero conflicting authoritative results and zero accepted jobs missing from records in the test campaign	Invariant audit
Reproducibility	Every successful job records resolved parameters, workload version, image digest, and artifact hashes	Database and artifact inspection
These thresholds are a pilot evaluation plan. They are not evidence of existing usage. Failure to reach the adoption targets should lead to user interviews, not invented scale claims.

4 Release scope
P0 Private pilot
Area	Required capability
Workloads	One approved CPU workload with immutable versions and validated JSON parameters
Submission	Browser form and API with persistent submission idempotency
Execution	Docker workers, one active lease per worker, configurable workspace concurrency
Recovery	Heartbeats, lease expiry, bounded retries, rejection of stale attempts
Results	Validated metrics and bounded output files with one authoritative publication
Visibility	Job list, job detail, attempt history, incremental logs, worker status
Controls	Cancellation, clone configuration, retry a failed or cancelled job as a new job
Access	Invite-only human access and distinct worker credentials
Operations	Health endpoints, metrics, persistent volumes, backup and restore instructions
Evidence	Reproducible integration tests and a scripted failure demonstration
P1 After pilot feedback
Parameter sweeps and a batch submission endpoint; side-by-side comparison of compatible runs; an approved inference benchmark workload; per-user fairness; S3-backed artifacts; and optional push updates instead of polling.

P2 Only when justified
GPU worker registration and capability matching, GPU provisioning, multi-step workflows with checkpoints, multiple workspaces, and additional deployment hosts with stronger availability requirements.

Outside the first release
Public code uploads, arbitrary shell commands, arbitrary user-selected images, notebook hosting, a visual workflow builder, recurring schedules, billing, cloud autoscaling, and exactly-once external side effects. Kubernetes and a separate message broker are unnecessary for the stated pilot.

5 Product vocabulary and guarantees
Term	Meaning
Job	One accepted logical request with immutable parameters and a stable ID
Attempt	One assignment to a worker; automatic recovery creates another attempt under the same job
Worker	A trusted process that obtains assignments and manages workload containers
Lease	A temporary grant allowing one attempt to report progress and publish a result
Fence	The attempt number checked against the job's current assignment to reject obsolete work
Artifact	A bounded output file uploaded for a particular attempt
Authoritative result	The published metrics and artifact references selected by a successful job commit
Rerun	A new logical job created from an existing configuration
Retry	Automatic creation of another attempt, subject to the original job's attempt limit
Required guarantees
Durable acceptance. A successful submission response means the job and submission key have committed to PostgreSQL. A lost HTTP response can be resolved by retrying the same key.

At least once execution within a bounded retry policy. A failure can cause computation to repeat. After the attempt budget is exhausted, the job reaches an explicit failed state.

At most one authoritative result per job. Only the currently authorized, unexpired attempt may publish. Publication and the transition to success occur in one database transaction.

Visible outcomes. An accepted job is never silently removed while active. It remains queryable until the stated retention period expires after termination.

Recovery of orchestration state. The first release preserves parameters, assignment state, attempts, and recorded outputs. A replacement attempt restarts the workload from the beginning. It does not resume at the interrupted Python instruction.

Bounded claims. Concurrency limits apply to valid leases. An isolated or orphaned container can continue briefly after its lease is lost. Stale output is rejected, and local watchdogs bound execution. The product must not promise that physical computation can never overlap.

6 User journeys and interface requirements
Submit and retrieve
The user signs in and chooses an approved workload.
The interface displays its description, input fields, fixed resource limits, and version.
The user supplies parameters and an optional label, then selects Run.
The browser creates a submission key for that action and keeps it while the outcome is uncertain.
On acceptance, the browser opens the stable job detail URL.
The page shows queue state, attempt history, logs, and any failure explanation.
On success, the user sees validated metrics and downloadable artifacts.
Repeated clicks or a network retry for the same action must not create extra logical jobs. Selecting Run again after an acknowledged submission is a new action with a new key.

Recover from a worker crash
The user sees that the worker stopped responding, that the attempt lost its lease, and that another attempt is scheduled. The interface preserves the original attempt's logs and explains whether retry capacity remains.

The user should not need to know about database locks or internal fencing to decide what to do. Useful copy is: “The worker stopped responding. Attempt 2 will start automatically.”

Cancel
Queued work is cancelled immediately. Running work first shows cancellation requested. The interface distinguishes a worker-confirmed stop from a cancellation recorded without worker confirmation. A result committed before the cancellation transaction wins remains successful.

Retry or clone
A failed or cancelled job has a Retry as new job action. It creates a new job linked to the original and leaves the old history unchanged. Clone configuration opens a prefilled form and supports intentionally changing parameters.

Required screens
Screen	Required information and actions
Jobs	Status, label, workload version, submitter, age, attempt count, filter, pagination
New run	Workload selector, parameter form, validation, resource limits, submit feedback
Job detail	Parameters, status, timestamps, metrics, files, logs, attempt timeline, cancel or retry
Workers	Last contact, online status, active assignment, enabled state, supported template versions
Operator view	Queue depth, recent recovery events, storage pressure, credential revocation controls
Interface states
An empty workspace explains how to create the first run. A queue with no online workers explains that accepted jobs are waiting for a worker. Invalid parameters identify individual fields. A failed API refresh preserves the last visible data and shows when it was last updated. Expired files display their retention status instead of a broken download.

Use text labels alongside status colors, keyboard-accessible controls, readable logs, and timestamps in the user's local timezone with UTC available in details. The client polls job status and logs every 2 seconds while a detail page is active and backs off when hidden or disconnected.

7 Functional requirements
ID	Priority	Requirement	Acceptance condition
SUB01	P0	Validate against the selected workload's schema and limits	Invalid requests return field errors and create no job
SUB02	P0	Resolve and store an immutable workload version	A later template release cannot change an existing job
SUB03	P0	Deduplicate a submission key within its retention period	Concurrent identical submissions return one job ID
SUB04	P0	Reject conflicting reuse of a key	Same key with a different effective request returns 409
EXE01	P0	Claim work transactionally	Two workers cannot obtain valid assignments for the same current attempt
EXE02	P0	Enforce worker and workspace lease limits	Simultaneous claims never exceed configured valid-lease capacity
EXE03	P0	Execute only the resolved approved workload	User input cannot replace the image or command
REC01	P0	Recover expired assignments	A recoverable job becomes eligible for another attempt
REC02	P0	Reject stale mutations	An old attempt cannot renew, complete, or publish for a new assignment
REC03	P0	Bound automatic attempts	Exhaustion produces an explicit failed job
RES01	P0	Validate result schema and artifact completeness	A successful exit alone cannot mark a job successful
RES02	P0	Publish one authoritative result atomically	Concurrent or repeated completion cannot replace accepted output
VIS01	P0	Retain separate attempt logs and events	Recovery does not overwrite the first attempt's diagnostics
CTL01	P0	Resolve cancellation and completion consistently	Transaction ordering determines one stable outcome
CTL02	P0	Create a new job for manual retry	Original terminal state and history remain unchanged
OPS01	P0	Preserve active jobs across process restart	Restart with intact volumes recovers without manual row edits
OPS02	P0	Separate workload and worker credentials	Workload containers receive no control-plane credentials
8 Job lifecycle
Public job states
State	Meaning	Normal next states
QUEUED	Accepted and eligible to be scheduled	RUNNING, CANCELLED
RUNNING	An attempt is assigned, including startup or result upload; an expired assignment can briefly await reconciliation	SUCCEEDED, RETRY_WAIT, FAILED, CANCEL_REQUESTED
RETRY_WAIT	A recoverable attempt ended and the next attempt is delayed	RUNNING, CANCELLED
CANCEL_REQUESTED	Cancellation won the race while an attempt was active	CANCELLED
SUCCEEDED	One authoritative result was committed	Terminal
FAILED	A permanent error occurred or retries were exhausted	Terminal
CANCELLED	The logical job will accept no further result	Terminal
Attempt phases
An attempt has status ACTIVE until termination and records STARTING, EXECUTING, or PUBLISHING as its phase. The public job remains RUNNING during these phases. Attempt terminal statuses are SUCCEEDED, FAILED, LOST, or CANCELLED. Error codes explain the terminal reason. If an assignment expires before the next recovery scan, the interface can show “Worker contact lost; recovery pending” using the lease timestamp.

A claim counts as an attempt even if the worker dies before container startup. Terminal job state is immutable. Changes are written through state-transition functions rather than scattered ad hoc updates.

Invariants
A job has at most one current attempt.
A job can have several historical attempts but only one authoritative result.
A terminal job cannot return to an active state.
A result commit references the job's current attempt and its resolved workload version.
An expired lease cannot be revived by a late heartbeat.
Cancellation prevents any later result publication for that job.
Every state change has an event recorded in the same transaction.
Automatic retries preserve the original workload version, parameters, and limits.
9 Scheduling and concurrency
Queue model
PostgreSQL is the source of truth for both job state and readiness. Workers poll a claim endpoint when idle. The claim path selects the oldest eligible job using row locks and SKIP LOCKED. PostgreSQL documents this pattern as useful for multiple consumers of a queue-like table [R1].

The pilot intentionally serializes capacity-changing operations with a workspace row lock. This makes the workspace limit easy to reason about at four slots. It is a throughput tradeoff to measure before replacing with a more complicated scheduler.

Claim transaction
Authenticate the worker and resolve its workspace.
Lock the workspace row.
Check for an existing assignment with the same worker and claim request ID.
If it exists and remains valid, return that assignment. If it is obsolete, return CLAIM_EXPIRED.
Verify that the worker has no other valid active lease.
Count valid active leases; return no work if workspace capacity is full.
Select and lock one eligible job ordered by ready time, creation time, and ID. Match an enabled workload version supported by the worker.
Increment the job's attempt number, insert the attempt, set current assignment and lease, and append an event.
Commit before returning assignment details.
Duplicate claim requests use the unique pair of worker ID and claim request ID. Worker authentication plus the assigned attempt ID and fence authorize updates; the fence is not treated as a secret. A lost claim response is retried with the same request ID. A successful empty response permits a fresh request ID on the next poll.

Capacity policy
Default workspace capacity is 4 valid leases, with one lease per worker. A STARTING, EXECUTING, PUBLISHING, or CANCEL_REQUESTED attempt occupies a slot while its lease remains valid. CPU limits must fit the actual host; four slots are a configuration example, not a hardware assumption.

The default admission limit is 500 queued or retry-waiting jobs. At that limit, new logical submissions return 429 with a retry hint. Replaying a known submission key still resolves the existing job before capacity checks. New-job creation and its capacity check acquire the same workspace lock used by claims, so simultaneous submissions cannot exceed the admission limit.

The first release uses oldest eligible work without a per-user fairness guarantee. A stalled worker does not reserve a slot after lease expiry. It may still consume physical CPU briefly, as described in the execution bounds.

Lock discipline
Operations that change capacity or current ownership lock workspace, job, and attempt in that order. Operations involving multiple jobs use a stable ID order. Log operations may omit the workspace lock but must never acquire it after a job lock. No database transaction remains open while a container runs or a file uploads.

10 Leases and failure recovery
Proposed defaults
Setting	Default	Purpose
Idle worker poll	1 second with jitter	Discover ready jobs
Heartbeat interval	5 seconds	Renew active assignment
Lease duration	30 seconds	Tolerate brief connection failures
Recovery scan	Every 2 seconds	Identify expired assignments
Maximum attempts	3 total	Bound automatic re-execution
Container startup allowance	30 seconds	Bound startup delays with pre-pulled images
Workload runtime	Up to 120 seconds	Bound the approved reference workload
Publication allowance	30 seconds	Bound result validation and upload
Overall attempt deadline	180 seconds after claim	Stop endless renewal
Graceful container stop	5 seconds	Allow cleanup before forceful stop
Cancellation deadline	15 seconds after request	Bound the logical cancellation process
These are operator-controlled defaults. A workload can set stricter limits. A heartbeat extends a lease only to the earliest of database time plus 30 seconds, the overall attempt deadline, and any cancellation deadline.

Ownership checks
Every heartbeat and terminal mutation verifies worker identity, attempt ID, fence, current job assignment, allowed state, and unexpired lease against the database clock. Ownership is checked during the mutation transaction, not only before entering it.

A worker uses a conservative monotonic renewal budget and stops its workload if it cannot confirm renewal before its local deadline. Client wall clocks do not decide database ownership. A paused process cannot provide a universal timely-stop guarantee; stale publication checks remain authoritative.

Recovery scan
The reconciler finds expired active attempts, locks each workspace and job, and rechecks expiry to avoid racing a heartbeat. It marks the old attempt LOST and invalidates ownership in the same transaction.

If cancellation was requested, the job becomes CANCELLED. Otherwise, a recoverable loss with remaining attempt budget enters RETRY_WAIT. Exhaustion produces FAILED with ATTEMPTS_EXHAUSTED. Recovery operations can be repeated safely by another reconciler.

Error classification
Error	Default policy
WORKER_LOST	Retry if attempts remain, with 0 to 2 seconds of jitter
WORKER_TEMPORARY_FAILURE	Retry with exponential delay of approximately 2 then 4 seconds plus jitter
IMAGE_UNAVAILABLE	Fail with an operator-actionable error; image should be pre-pulled
WORKLOAD_ERROR	Fail; rerunning deterministic invalid logic rarely helps
INVALID_RESULT	Fail and retain diagnostics
TIMEOUT	Fail; user can clone with an approved larger limit in a later release
OOM_KILLED	Fail with memory-limit explanation
ARTIFACT_STORAGE_FULL	Fail explicitly if publication cannot finish within the attempt deadline
USER_CANCELLED	Cancel; never automatically retry
Temporary API errors during logs or uploads are retried within the same valid attempt. They do not immediately create a new attempt. The workload cannot choose arbitrary retry policy; any retryable workload error must be declared in its approved contract.

Disconnected or orphaned containers
Each container has an in-container runtime watchdog that remains active if the worker supervisor dies. The worker also labels containers with worker, job, and attempt IDs. On startup it enumerates its own containers and stops those without a valid assignment before claiming new work.

The workload watchdog and worker stop path bound ordinary orphan execution. A host or kernel failure is outside the process-level timing guarantee. Revoking a worker credential blocks further API use, invalidates its active assignment, and requests local cleanup when reachable.

Each supervisor has a distinct registered worker identity. Separate supervisor processes must not share a worker credential or local execution directory.

Dependency outage
During a database outage, new work is not acknowledged and no new leases are issued. Workers stop when renewal cannot be confirmed. After recovery, the reconciler resumes from durable state. Temporary control-plane unavailability may cause useful computation to be repeated; it must not allow obsolete output to overwrite a result.

11 Results and artifact publication
Workload output
A successful workload produces metrics.json plus zero or more allowlisted files. The worker validates filenames, size limits, schema, and hashes. Exit code zero without the required output is INVALID_RESULT.

The reference result contains the resolved input configuration, workload-specific numeric metrics, and workload runtime measured by the worker. Infrastructure timing such as queue delay is recorded separately by the control plane.

Staging
The worker uploads artifacts through an authenticated attempt-scoped API. The API first verifies the assignment, streams into a temporary file, computes its checksum, flushes it to durable storage, and atomically renames it. It then rechecks ownership before registering a STAGED artifact row.

An uploaded object is immutable. Repeating the same artifact name with the same hash returns the existing staged record; changing its contents returns 409. A crash after writing bytes but before metadata commits leaves an unreferenced file eligible for cleanup.

The workload container receives no artifact-store credentials. Local output directories and server-side staged files belong to a specific attempt.

Publication transaction
Lock workspace, job, and current attempt.
Verify allowed state, worker, fence, lease, and overall deadline.
Verify required artifact rows are staged, match hashes, and reference durably stored files.
Validate metrics against the selected workload's result schema.
Set the authoritative attempt and artifact references.
Mark attempt and job SUCCEEDED and append the event.
Commit, then return the canonical result.
If success commits but the response is lost, a repeated completion from the same authenticated attempt with the same manifest returns success. This replay check occurs before rejecting an expired lease on an already committed success. A different manifest or a different attempt returns 409.

Ambiguous completion example
Attempt 1 computes an output but loses its lease before publication. Attempt 2 is assigned and publishes successfully. If attempt 1 reconnects, its completion is rejected even if its local computation ended earlier. Finishing computation does not establish authority; a valid publication commit does.

Cancellation race
Completion and cancellation lock the same job. If success commits first, cancellation returns the already successful state. If cancellation commits first, completion cannot publish. The first release does not discard a successful committed result to satisfy a later cancel request.

Queued or retry-waiting work becomes CANCELLED in the cancellation transaction. Running work enters CANCEL_REQUESTED. A worker acknowledges stopping its container; otherwise the reconciler records logical cancellation when the earlier of its lease expiry and cancellation deadline is reached. Store whether cleanup was confirmed. A late authenticated acknowledgement may update that diagnostic flag and append an event, but cannot change terminal job state or publish a result.

Retention
Keep active job metadata until terminal. Keep terminal job metadata, submission-key records, and events for 30 days after termination. Keep logs and published artifacts for 7 days after termination. Keep staged artifacts until the attempt terminates, then clean abandoned staging after 24 hours.

A cleanup task marks files expired and removes result download availability before deleting the underlying objects. Metadata retains hashes and the fact that files expired. Cleanup must never remove an active attempt's files or an unexpired published result.

12 Logs and event history
The worker captures stdout and stderr and uploads bounded chunks approximately once per second. Every chunk has attempt ID, monotonically increasing sequence number, stream, timestamp, and checksum.

The database uniquely identifies chunks by attempt ID and sequence. Repeating identical content is safe; different content for an existing sequence returns 409. The interface orders by sequence, not arrival timestamp, and identifies the attempt for every displayed log stream.

Default limits are 16 KiB per displayed line, 5 MiB total per attempt, and bounded in-memory buffering. When the limit is reached, record a visible truncation event and continue executing. Truncating diagnostic logs does not fail a job.

Logs already acknowledged by the API survive restart. A sudden worker loss may lose its final buffered lines; the interface must not imply that logs are a complete execution audit.

Events provide the durable audit: submission, claim, startup, execution, retry decision, lease loss, cancellation, terminal error, result commit, and retention expiry. The state change and its event commit together.

13 Workload contract
Registration
Approved workloads are defined in the repository and registered by an operator command. Each version includes a stable name, version, pinned image digest, fixed command array, parameter schema, result schema, supported platform, resource profile, and runtime limit.

Versions are immutable. Registering v2 never changes v1. Disabling a version prevents new submissions; already accepted jobs retain their resolved definition unless an operator explicitly cancels them.

Reference workload
Implement numeric_experiment v1 as a deterministic, seeded Python numerical experiment using NumPy. Parameters include seed, input size, and bounded iteration count. It produces metrics.json and an optional small CSV output.

The purpose is to verify scheduling, reproducibility, and recovery on ordinary hardware. It is a demonstration workload; it should not be presented as a sophisticated scientific simulation. Before the pilot ends, register one workload that a collaborator actually needs.

Execution inputs
The worker mounts an immutable parameters file read-only and a dedicated output directory writable. The command is chosen by the template, constructed as an argument array, and never assembled from user-supplied shell text.

The workload has no network access in P0. Data and dependencies must be included in the approved image or a template-owned read-only input. External mutations such as payments or arbitrary webhooks are unsupported because retrying those actions requires additional side-effect contracts.

Resource profile
Default reference limits are 1 CPU, 512 MiB memory, no swap beyond the memory limit, 64 processes, and 120 seconds of execution. Use a non-root workload user, drop capabilities, enable no-new-privileges, keep the image filesystem read-only, and provide dedicated writable temporary and output locations.

Docker does not apply CPU or memory limits automatically; these must be configured and verified on the release host [R2]. Output storage also needs explicit enforcement. A plain host bind mount is not a disk quota. P0 uses a dedicated execution scratch volume, monitors per-attempt output growth, and stops a workload that exceeds a 32 MiB scratch allowance. Monitoring can overshoot between checks; this is distinct from the hard upload limit. Reserve control-plane disk space and bound the total execution scratch filesystem. A strict per-attempt filesystem quota can follow if a useful workload requires it.

The total uploaded artifact limit is 10 MiB per attempt, including metrics. Metrics JSON is limited to 256 KiB. Reject symlinks, path traversal, devices, and unexpected filenames during collection.

14 Architecture and technology decisions
Component	Choice	Reason
Backend	Python and FastAPI	Familiar stack and typed request validation
Persistence	PostgreSQL with SQLAlchemy and Alembic	Transactional state, row locking, auditable migrations
Coordination	PostgreSQL queue and leases	One durable system to reason about at pilot scale
Workers	Python supervisor and Docker SDK	Explicit lifecycle control with a small execution surface
Frontend	React, TypeScript, Vite, TanStack Query	Focused internal interface with polling and caching
Artifacts	Persistent filesystem volume behind the API	Works with remote workers without sharing a host path
Human login	GitHub OAuth through a maintained library	Avoid implementing passwords; invite-only identity mapping
Metrics	Structured logs and a Prometheus-compatible endpoint	Reproducible failure and latency measurements
Local setup	Docker Compose for control services plus a host worker process	Keep Docker daemon access confined to the worker supervisor
Tests	pytest, real PostgreSQL, real Docker, browser smoke tests	Verify the actual concurrency and execution boundaries
The API and reconciler share one backend codebase and database. The reconciler is a separate process so scheduling and cleanup do not depend on browser traffic. Multiple reconcilers must remain safe through locking and conditional updates.

The API never needs Docker daemon access. Only the trusted supervisor can launch containers. A workload container never receives the Docker socket or supervisor credentials.

The first release deliberately implements a small job protocol. It does not claim Temporal-style replay of arbitrary workflow steps. Temporal's durable execution model is a useful reference for separating preserved orchestration state from failed work [R3].

15 Data model
Use UUID identifiers, UTC timestamptz values, explicit enums or checked text states, and database constraints for uniqueness. Database time governs leases. Keep protocol state in columns rather than only in logs.

Entity	Essential fields
workspaces	id, name, max_active_leases, max_waiting_jobs
users	id, GitHub numeric identity, display name, role, enabled
sessions	hashed opaque token, user_id, expiry, revoked_at
api_tokens	id, user_id, token_hash, expiry, revoked_at, last_used_at
workload_versions	id, name, version, digest, command, input_schema, result_schema, resource_profile, enabled
jobs	id, workspace_id, owner_id, workload_version_id, resolved_parameters, resolved_limits, status, group_id, label, current_attempt_id, attempt_count, max_attempts, ready_at, cancellation_requested_at, authoritative_attempt_id, created_at, finished_at, parent_job_id
submission_keys	workspace_id, actor_id, operation, key, canonical_request_hash, job_id, created_at, expires_at
workers	id, workspace_id, credential_hash, enabled, supported_versions, last_seen_at
attempts	id, job_id, attempt_no, worker_id, claim_request_id, phase, status, lease_expires_at, attempt_deadline_at, started_at, finished_at, exit_code, error_code, completion_manifest_hash, cleanup_confirmed
log_chunks	attempt_id, sequence, stream, payload, payload_hash, ingested_at
artifacts	id, attempt_id, name, storage_key, size_bytes, sha256, state, created_at, expires_at
job_events	id, job_id, attempt_id, event_type, safe_details, created_at
job_results	job_id as primary key, attempt_id, validated_metrics, manifest_hash, committed_at
The authoritative attempt ID and job_results row are written together in the publication transaction. They must agree. The result row's job primary key is an additional guard against two authoritative publications. Composite foreign keys should ensure that a job's current and authoritative attempts, and a result's attempt, actually belong to that job.

Constraints and indexes
Unique workload name and version.
Unique job and attempt number.
Unique worker and claim request ID for nonempty assignments.
Unique workspace, actor, operation, and submission key.
Unique attempt and artifact name.
Unique attempt and log sequence.
Partial index over ready jobs by ready_at, created_at, and id.
Index over active attempt lease expiry for recovery scans.
Index over workspace, creation time, and job ID for stable pagination.
Index over job ID and event ID for incremental history.
Jobs store a resolved snapshot of the effective limits and parameters, including schema defaults. Submission hashing uses a canonical representation of that effective request. Labels and grouping fields are included if they are part of the accepted body.

For request values containing numbers, choose one documented canonical JSON algorithm and test numeric representations and defaults explicitly. Hashing raw incoming byte order is insufficient.

16 API contracts
All ordinary routes are workspace-authorized. All worker routes require a separate worker credential. Browser sessions and worker credentials are not interchangeable. A versioned error envelope includes code, message, optional field_errors, retryable, and request_id.

Human and client routes
Method and route	Purpose	Key behavior
GET /v1/workloads	List enabled definitions	Includes schema, version, and fixed limits
POST /v1/jobs	Submit one job	Requires Idempotency-Key; returns 201 for new, 200 for replay
GET /v1/jobs	List and filter jobs	Cursor pagination with stable created_at and ID ordering
GET /v1/jobs/{id}	Read job and current summary	Includes resolved configuration and permitted actions
GET /v1/jobs/{id}/attempts	Read attempt history	Includes retry and lease-loss reasons
GET /v1/jobs/{id}/logs	Fetch chunks after a sequence for an attempt	Bounded page size and next cursor
GET /v1/jobs/{id}/events	Read durable lifecycle events	Incremental cursor
GET /v1/jobs/{id}/artifacts	List published files	Includes hashes and expiration
GET /v1/artifacts/{id}/download	Download an authorized published artifact	Returns 410 after expiry
POST /v1/jobs/{id}/cancel	Request cancellation	Idempotent effect; returns canonical current state
POST /v1/jobs/{id}/retry	Create a new job from FAILED or CANCELLED	New submission key; parent_job_id links history
GET /v1/workers	Read operator-visible worker status	Credentials are never returned
Submission example
POST /v1/jobs
Idempotency-Key: client-generated-unique-action-id
Content-Type: application/json
{
  "workload": {
    "name": "numeric_experiment",
    "version": "1"
  },
  "parameters": {
    "seed": 42,
    "input_size": 512,
    "iterations": 100
  },
  "label": "baseline experiment"
}
{
  "id": "example-job-uuid",
  "status": "QUEUED",
  "attempt_count": 0,
  "max_attempts": 3,
  "url": "/jobs/example-job-uuid"
}
Identifiers above are illustrative. Actual API identifiers are UUIDs. The server resolves defaults and immutable workload metadata before storing the job.

An idempotency key is limited to 128 characters and scoped to workspace, actor, and operation. Its mapping persists through the job's active life and for 30 days after termination. Set its expiration when the job terminates, not at initial submission. Reusing the key after that documented expiry can create a new job.

After authentication, resolve an existing key before applying new-submission admission or enabled-version checks. Compare against the original resolved workload definition, which remains stored even if new submissions to that version are disabled. A legitimate replay must still resolve its earlier acceptance.

Worker routes
Method and route	Required input or outcome
POST /internal/v1/claims	claim_request_id; returns assignment or 204
POST /internal/v1/attempts/{id}/started	Fence and container metadata; records execution start
POST /internal/v1/attempts/{id}/heartbeat	Fence; returns lease information and cancellation status
PUT /internal/v1/attempts/{id}/logs/{sequence}	Fence, stream, payload, checksum
PUT /internal/v1/attempts/{id}/artifacts/{name}	Fence, bounded bytes, checksum
POST /internal/v1/attempts/{id}/complete	Fence, outcome, metrics, artifact manifest, or failure reason
POST /internal/v1/attempts/{id}/cancelled	Fence and cleanup confirmation
An assignment returns job ID, attempt ID, attempt number, image digest, fixed command, resolved parameters, resource limits, lease information, and attempt deadline. The worker credential identifies the worker; caller-supplied worker IDs cannot select another identity.

Important response codes
Code	Meaning
401 or 403	Missing identity or action not permitted
404	Resource unavailable to the caller
409	Conflicting key, stale attempt, invalid transition, or different completion manifest
410	Retained metadata exists but requested artifact expired
422	Parameter or result schema invalid
429	Admission or caller rate limit
503	Required dependency unavailable or admission paused for storage pressure
17 Access and execution boundaries
The private pilot has one shared workspace with contributor and operator roles. Contributors can read workspace jobs and artifacts, submit jobs, and cancel their own jobs. Operators can also cancel team jobs, manage workers, and register or disable workload versions. The interface makes shared visibility clear.

Use GitHub OAuth through a maintained library with callback validation and an allowlist of numeric GitHub identities. Store opaque session tokens as hashes, use HttpOnly and SameSite cookies, enable Secure cookies over HTTPS, and apply CSRF protection to browser mutations. A documented localhost development mode may use an explicit demo identity and must fail closed if enabled on a nonlocal deployment.

For the CLI and demonstration scripts, an operator can issue an expiring user-scoped API token through a management command. Store only its hash and show the raw value once. It has the same permissions as its user, is individually revocable, and is accepted as a bearer token by ordinary API routes. It does not authenticate worker routes. Creating or revoking these tokens does not require a separate settings interface in P0.

Worker credentials are independently generated, hashed at rest, scoped to one worker, and revocable. They are held by the supervisor and never mounted into the workload. A worker can mutate only its own valid assignments.

Approved code is the execution boundary for P0. Docker resource controls and restricted execution reduce accidental damage; the product does not offer a public sandbox for hostile code. The worker supervisor's Docker access is privileged infrastructure access and is confined to a dedicated execution host.

Artifacts and logs must not contain company source code, tax filings, payment data, or production credentials. Demonstration workloads and the public repository use public or synthetic inputs.

18 Reliability and performance targets
Reference benchmark environment
Use a documented Linux machine with 8 vCPUs, 16 GiB RAM, local SSD, PostgreSQL, and four warm workers each limited to one CPU. Record CPU model, architecture, OS, database version, image digests, and actual container limits. A smaller local development setup is valid, but its measurements must be labeled separately.

Pre-pull images and separate startup measurements from steady-state queue measurements. Hardware and versions are recorded facts at benchmark time, not assumptions about a future hosted machine.

Measure	Proposed target	Conditions
Submission latency	p95 below 300 ms	100 submissions at 10 per second, healthy local dependencies, no artifact upload load
Dispatch delay	p95 below 3 seconds	Ready job and idle compatible warm worker
Replacement assignment	p95 below 40 seconds after worker termination	Lease configuration above, healthy database, spare compatible capacity
Detail freshness	Within 3 seconds of committed state	Active browser polling and healthy network
Confirmed cancellation	Within 15 seconds	Healthy worker and control channel
Result conflicts	Zero	Concurrent and delayed completion tests
Accepted jobs missing	Zero	Process restarts and fault campaign with intact volumes
Replacement assignment time excludes rerunning the workload. A 40-second reassignment target is not a promise to finish a 120-second experiment in 40 seconds.

The pilot must survive API, worker, and reconciler process restarts with durable volumes intact. Host loss and disk failure require backup recovery; there is no high-availability or zero-data-loss claim for the single-host deployment.

Record median, p95, sample count, workload duration, queue depth, retry rate, and failures. Compare only equivalent configurations. Do not turn a favorable synthetic run into a production-scale claim.

19 Observability and operations
Required measurements
Track accepted and rejected submissions, valid active leases, ready queue depth, oldest ready-job age, claims, retries by reason, expired leases, rejected stale mutations, job outcomes, queue delay, execution time, replacement-assignment time, cancellation time, API latency, artifact failures, and storage use.

Use bounded labels such as workload version, status, and error code. Put job and attempt IDs in structured logs rather than high-cardinality metric labels.

Health and readiness
Liveness reports that a process is responsive. API readiness verifies database connectivity and artifact-store writability. A worker reports online only if it can reach the API and use Docker. Zero workers does not make submission invalid; it makes queued waiting visible.

The operator view highlights an old ready queue with no compatible worker, repeated lease losses, low disk space, and a stopped reconciler. The last successful recovery scan is recorded.

Storage and retention operations
Maintain separate persistent volumes for PostgreSQL and server artifacts. At a configured high-water disk threshold, pause new logical submissions with an explicit retryable error while preserving existing-key resolution and job reads. Reserve working space for current uploads and cleanup.

Log and artifact limits are enforced while receiving data, not after unlimited buffering. Configure container log rotation and host output cleanup. A daily cleanup command is repeatable and records what expired.

Backup and restore
For the pilot, document a maintenance procedure that pauses admission and claims, drains or cancels active attempts, records a database backup and the corresponding artifact volume, and then resumes operation. This avoids pretending independent live copies form a consistent backup.

Verify one restore into a clean deployment. Record backup age and expected recovery point. Backup creation is an operator action; it does not justify claiming continuous recovery.

Deployment
The repository starts the API, database, reconciler, and UI through a documented local command. A separate host-side worker supervisor uses the local Docker daemon. Configuration is validated at startup and secrets are supplied through environment or secret files excluded from source control.

A private pilot deployment uses HTTPS and authenticated access. Deployment and any paid compute provisioning are separate actions from implementing this specification.

20 Verification and failure scenarios
Tests must run the concurrency-sensitive paths against real PostgreSQL. SQLite cannot validate the required locking behavior. At least one integration suite launches real workload containers and terminates actual worker processes.

Scenario	Expected outcome
Invalid parameters	422; no accepted job or submission mapping
Two simultaneous submissions with one key	One logical job and two responses resolving to it
Same key with different parameters	409; original job unchanged
Submission commits but response disappears	Replay returns the existing job
Two workers claim one ready job	Only one current valid assignment
Claim commits but response disappears	Same claim request resolves the same assignment
Parallel claims near the capacity limit	Valid lease count remains within the workspace limit
Worker exits before container startup	Lease expires; replacement attempt or explicit exhausted failure
Worker exits during computation	Same logical job remains visible and recovery is automatic
Worker disconnects but its container continues	New attempt may compute; obsolete completion is rejected
Heartbeat arrives after lease expiry	It cannot revive the old attempt, even before the reconciler scans
Container exits successfully without valid metrics	INVALID_RESULT; no published result
Artifact upload fails halfway	No success; incomplete file cleaned up
Bytes persist but artifact metadata does not	Orphan staging file is cleaned after its safe interval
Completion commits but response disappears	Identical completion replay returns canonical success
Two different completion manifests arrive	First valid commit remains authoritative; conflict is reported
Old attempt completes after a replacement	409; current result unchanged
Cancel queued work	Immediate CANCELLED and no subsequent claim
Cancel and completion race	Exactly one permitted terminal outcome based on transaction order
Cancel an unreachable worker	Logical cancellation completes; cleanup confirmation remains false
Runtime or memory limit exceeded	Explicit TIMEOUT or OOM_KILLED; no endless retry
Workload floods stdout	Bounded logs and visible truncation; worker remains responsive
API or reconciler restarts	Jobs and events remain consistent
Database temporarily unavailable	No false acceptance; renewal loss handled; recovery after return
Worker restarts with an orphaned container	Reconciles its labeled containers before new claims
Unauthorized caller requests a mutation	Denied; no job or lease changes
Artifact retention expires	Metadata remains and download returns 410
Failure campaign
Run at least 500 accepted jobs with 50 deliberate interruptions distributed across startup, computation, upload, and completion response handling. Include deterministic race barriers so rare cases are reproducible.

After the campaign, audit every accepted job, attempt sequence, result reference, terminal event, and artifact manifest. Explicit failed or cancelled jobs are valid outcomes when the injected failure or attempt budget requires them. “No lost jobs” means no accepted job is missing or stranded by a protocol bug; it does not mean every experiment succeeds.

Before the audit, restore healthy dependencies and allow the documented deadlines and retries to finish. Separately report intentionally waiting jobs if all workers remain offline.

21 Milestones and release gates
The following is a planning estimate of approximately 80 to 120 focused hours, depending on familiarity with OAuth, Docker lifecycle control, and concurrent database code. Re-estimate after the first working slice. Milestones are ordered by evidence and have no assumed calendar commitment.

Milestone	Deliverable	Exit gate
M1 Run one job	Approved workload, schema validation, database record, one real container, stored output	A job completes through the API with reproducible metadata
M2 Coordinate workers	Transactional claims, submission and claim idempotency, concurrency limit	Parallel claim and lost-response tests pass
M3 Recover correctly	Leases, bounded retries, stale-write checks, cancellation, staged publication	Kill-worker and conflicting-completion tests pass
M4 Make it usable	Login, job screens, logs, artifacts, worker view	A collaborator submits and retrieves a run unaided
M5 Prove and pilot	Failure campaign, measurements, runbook, actual team workload	Release checklist and pilot evidence are complete
Build a thin UI early if it helps debugging, but prioritize the M3 correctness gate before polishing visual details. Do not add GPU orchestration or multi-step workflows until the single-job protocol is demonstrated.

Release checklist
All P0 requirements have linked evidence.
The invariant audit reports no violations.
Process restart, cancellation race, stale completion, and lost response cases pass.
Resource and output limits are verified on the release host.
A clean setup follows the README without undocumented manual fixes.
Human and worker permissions are tested.
One backup has been restored successfully.
The demonstration can be repeated from a script.
Known limitations and measured results are documented accurately.
At least one collaborator has used a useful approved workload.
22 Pilot and demonstration
Pilot sequence
Recruit 3 prospective users from one team. Observe their existing workflow, register one useful approved workload, and onboard them through the interface. Collect feedback on submission clarity, failure explanations, result retrieval, and whether they would choose the platform for another run.

Record a baseline such as manual setup steps or time spent restarting interrupted work. Claim an improvement only if the same task is measured before and after.

Demonstration sequence
Start the reference environment and show worker capacity.
Submit a group of 20 small jobs through the API or included CLI.
Open a job and show parameters, live logs, and the current attempt.
Terminate its supervisor while the workload is active.
Show lease loss, the recorded reason, and automatic replacement.
Run a test that delays an obsolete attempt's completion until after replacement.
Show rejection of stale output and one authoritative result.
Download the output and display version and hash metadata.
The CLI can submit a larger campaign with one key per job and an optional group ID. It must preserve keys across uncertain submissions and report partial failures. A transactional batch endpoint is deferred to P1.

Resume evidence to preserve
Keep a public architecture explanation, state-transition specification, reproducible failure scripts, raw benchmark configuration and results, and a short demonstration video. Keep a separate factual pilot usage note.

A future resume bullet should describe what was actually implemented and measured. Its structure can be: “Built a self-service experiment platform with PostgreSQL-backed scheduling, worker recovery, and attempt-scoped result publication; validated [measured campaign] and supported [verified usage].” Placeholders must be replaced with recorded facts or removed.

23 Risks and decisions to revisit
Risk	Consequence	Mitigation or revisit trigger
Scope expands into a general cloud platform	Long build with little completed evidence	Hold to one workspace and one approved execution contract
Tool repeats experience without adding depth	Weak incremental project value	Demonstrate ownership protocol, failure evidence, and independent use
No useful workload emerges	Polished infrastructure with little adoption	Interview a collaborator before expanding the interface
Heartbeats and result publication race	Conflicting state or accepted obsolete output	Transactional checks and deterministic race tests
Supervisor dies while a container runs	Duplicate computation and temporary overuse	Watchdog, container labels, startup cleanup, and fenced publication
Artifact disk fills	Failures after useful compute	Limits, admission pause, cleanup, and explicit publication errors
Workspace lock becomes a bottleneck	Claim latency rises	Measure lock wait before changing coordination strategy
A script needs network side effects	Repeated execution can repeat external actions	Keep P0 workload contract side-effect-free; design an explicit later contract
GPU integration dominates the schedule	Higher cost and harder reproducibility	Add it only after the CPU reliability and pilot gates
Defaults in this PRD are decisions that permit implementation to start. Pilot feedback may change the first useful workload, the time limit, retention, and worker capacity. Changing execution guarantees or cancellation semantics requires updating the specification and tests together.

24 Repository handoff
The intended repository has clear areas for the API, domain state transitions, database models and migrations, reconciler, worker supervisor, approved workloads, web interface, integration tests, and failure demonstration scripts.

Required root documentation includes setup instructions, configuration reference, architecture, job lifecycle and invariants, workload authoring guide, measured benchmark report, failure test guide, and operator runbook.

Use one shared protocol definition for states and errors where practical, while keeping workload code independent of worker credentials and database access. All schema and resource defaults should be visible in configuration and described in the workload contract.

The first implementation task is M1: accept a validated configuration, persist one job, run one real approved container, and retrieve a validated result through the API. Establish that vertical slice before implementing the full interface.

25 References
These primary sources inform specific design choices. The product's limits, targets, and policies are proposed decisions rather than claims made by these sources.

R1 PostgreSQL SELECT locking clauses. SKIP LOCKED can support multiple consumers of a queue-like table; it does not provide a generally consistent read.
R2 Docker resource constraints. CPU and memory restrictions require explicit runtime configuration and depend on host support.
R3 Temporal durable execution. Preserving orchestration progress and handling failure are distinct from assuming individual work never repeats. Experiment Runner implements a smaller job-level protocol.
References accessed November 27, 2026. Pin implementation dependencies and record the actual versions used when implementation begins.





