# Experiment Runner

Experiment Runner is a private platform for submitting approved Python experiments and retrieving their results. The reliability protocol and release scope are defined in [specs.md](specs.md). Work is divided into commit-sized parts in [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md).

## Current state

Part 1 provides the approved `numeric_experiment` v1 workload and its versioned input and result schemas. Part 2 adds PostgreSQL migrations, immutable workload registration, validated and idempotent submissions, and job reads. Part 3 adds worker credentials, attempt records, and a host-side Docker supervisor. Part 4 verifies concurrent claims, workspace capacity, worker compatibility, and claim retries against PostgreSQL. Part 5 adds renewable leases, a reconciler, bounded retries, and stale-attempt rejection. Part 6 adds attempt-scoped artifact uploads and atomic result publication. Part 7 adds cancellation and manual retry as a new linked job. Part 8 adds incremental attempt logs, event pages, authorized artifact downloads, and retention cleanup. Part 9 is underway: invited users can use expiring API tokens or GitHub browser sign-in. The job and worker screens remain to be built.

## Run the reference workload locally

Use Python 3.13 and install the development dependencies:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest
```

To inspect one result without Docker:

```sh
mkdir -p run-output
.venv/bin/python workloads/numeric_experiment/v1/run.py \
  --parameters workloads/numeric_experiment/v1/example-parameters.json \
  --output-dir run-output
```

The script writes `metrics.json` and `values.csv`. It rejects invalid parameters before creating output files. The host worker supplies the same fixed command, a read-only parameters file, a dedicated output directory, and the limits in the workload definition.

The image can be built with `docker build -t experiment-runner/numeric-experiment:1 workloads/numeric_experiment/v1` when Docker is running. Registration records the local image ID (`sha256:…`) as the immutable execution reference; the tag is only a build label.

## Run the first complete job locally

Start PostgreSQL and install the dependencies above. Docker Compose binds PostgreSQL to loopback and keeps its data in a named volume:

```sh
docker compose up -d postgres
cp .env.example .env
set -a; . ./.env; set +a
.venv/bin/alembic -c backend/alembic.ini upgrade head
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli init-demo
```

Build the approved image and register its local image ID. Registration rejects changes to an existing workload version:

```sh
docker build -t experiment-runner/numeric-experiment:1 workloads/numeric_experiment/v1
IMAGE_DIGEST=$(docker image inspect --format '{{.Id}}' experiment-runner/numeric-experiment:1)
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli register-workload \
  --definition workloads/numeric_experiment/v1/definition.json \
  --image-digest "$IMAGE_DIGEST"
```

Register a host worker and save the credential printed once. The API stores only its hash.

```sh
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli register-worker \
  --name local-worker --workload numeric_experiment:1
```

Run the API on loopback and submit a job:

```sh
.venv/bin/uvicorn --factory experiment_runner.api:create_app --app-dir backend --host 127.0.0.1 --port 8000
```

Start the reconciler in another terminal with the same database environment. It scans for lost assignments every two seconds and can also run one scan with `--once`.

```sh
set -a; . ./.env; set +a
PYTHONPATH=backend .venv/bin/python -m experiment_runner.reconciler
```

```sh
curl -X POST http://127.0.0.1:8000/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: first-run' \
  -d '{"workload":{"name":"numeric_experiment","version":"1"},"parameters":{"seed":42,"input_size":512,"iterations":100}}'
```

Run one assignment from a second terminal, setting the saved credential there. The Docker SDK uses `DOCKER_HOST` when set; for Colima, point it to that runtime's socket. The supervisor may also run without `--once` to keep polling.

```sh
export EXPERIMENT_RUNNER_WORKER_TOKEN='paste-the-credential-shown-once'
.venv/bin/python worker/supervisor.py --once
```

The response includes a stable job ID. Repeat the same request and key to retrieve it again. `GET /v1/jobs/{id}` returns its status and, after success, validated metrics. `GET /v1/jobs/{id}/attempts` shows the assignment. Demo access uses one fixed identity and rejects non-loopback clients; it is disabled unless `EXPERIMENT_RUNNER_DEMO_MODE=true`.

`POST /v1/jobs/{id}/cancel` is safe to repeat. Queued work cancels immediately. Running work enters `CANCEL_REQUESTED`; the worker stops its container and confirms cleanup, or the reconciler records logical cancellation by the 15-second deadline. `GET /v1/jobs/{id}/attempts` includes `cleanup_confirmed` so those outcomes remain distinct. For a failed or cancelled job, `POST /v1/jobs/{id}/retry` requires a new `Idempotency-Key` and creates a queued job with `parent_job_id` pointing to the original. Repeating that key returns the same new job. To clone with changed parameters, use the workload and parameters from `GET /v1/jobs/{id}` in a new `POST /v1/jobs` request with a new key.

## Invite users and issue API tokens

For a non-demo workspace, create the workspace, invite a user by their **numeric** GitHub ID, and issue an expiring token. The token is shown only once; only its SHA-256 hash is stored. Keep the raw token outside source control. Use HTTPS when sending it to a nonlocal API.

```sh
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli create-workspace --name team
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli invite-user \
  --workspace team --github-id 12345678 --name 'Team member' --role contributor
PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli issue-token \
  --github-id 12345678 --label 'demo script' --days 30
```

Set `EXPERIMENT_RUNNER_DEMO_MODE=false` for the API and pass the shown token as `Authorization: Bearer er_user_…` to human `/v1` routes. `GET /v1/me` returns the authenticated user's ID, role, and workspace. A token follows its user's permissions: contributors can read workspace jobs and cancel or retry their own jobs; operators can also control other users' jobs. Worker credentials only authenticate `/internal/v1` routes. Revoke a token by its printed ID with `PYTHONPATH=backend .venv/bin/python -m experiment_runner.cli revoke-token --id TOKEN_ID`. Tokens expire after the requested 1 to 365 days; disabled users lose access immediately. Local demo access remains available only when demo mode is explicitly enabled and the client is on loopback. GitHub login and browser sessions are still pending.

Register workers for the new workspace with `register-worker --workspace team --name NAME --workload numeric_experiment:1`; the command defaults to the local `demo` workspace otherwise.

## GitHub browser sign-in

Register a [GitHub OAuth app](https://docs.github.com/en/apps/oauth-apps/building-oauth-apps/creating-an-oauth-app) with callback URL `https://YOUR_HOST/auth/github/callback`. Set `EXPERIMENT_RUNNER_PUBLIC_BASE_URL` to that HTTPS origin, plus `EXPERIMENT_RUNNER_GITHUB_CLIENT_ID`, `EXPERIMENT_RUNNER_GITHUB_CLIENT_SECRET`, and a random `EXPERIMENT_RUNNER_OAUTH_STATE_SECRET` of at least 32 characters. For localhost development, an `http://localhost:8000` origin and callback are accepted. The public URL must match the GitHub app callback origin; do not place the API behind a different browser-facing origin.

Invite each collaborator by numeric GitHub ID with `invite-user` before they sign in. `GET /auth/github/login` starts the OAuth flow. The callback checks GitHub's current `/user` identity against the invite, creates a seven-day browser session, and redirects to `/v1/me` until the web interface is added. The session cookie is HttpOnly and SameSite=Lax; it is Secure on HTTPS. A separate readable `er_csrf` cookie carries a token that same-origin browser code must send as `X-CSRF-Token` on human API mutations and `POST /auth/logout`. Only token hashes are stored; logout revokes the current browser session. The daily retention command deletes expired and revoked sessions. API bearer tokens and worker credentials remain separate from browser sessions.

The worker uploads `metrics.json` and any optional allowlisted output through the API. The API stores staged files under `EXPERIMENT_RUNNER_ARTIFACT_ROOT` (default `run-output/artifacts`), validates their checksums and limits, and commits their metadata with the result. Keep this directory on persistent storage in a deployment. `GET /v1/jobs/{id}` returns validated metrics and committed artifact metadata. `GET /v1/jobs/{id}/artifacts` lists published files and their hashes; `GET /v1/artifacts/{artifact_id}/download` serves an authorized file until it expires, then returns 410.

Each worker has one active assignment at a time. Claims obey the workspace's active lease limit, skip workload versions the worker does not support or that an operator has disabled, and replay the same assignment when a worker retries its claim request ID after losing a response. A successful empty claim returns 204 so the worker can poll again with a new request ID.

Workers renew a 30-second lease every five seconds until the 180-second attempt deadline. The supervisor stops its container if renewal is denied or its local lease budget runs out. The reconciler marks expired or revoked assignments lost, schedules a replacement while the three-attempt budget remains, and records `ATTEMPTS_EXHAUSTED` on the job after the final loss. Temporary worker failures use a short increasing delay; workload failures remain terminal.

The supervisor streams container stdout and stderr in bounded chunks. `GET /v1/jobs/{id}/logs?attempt_id={attempt_id}&after=0` returns ordered chunks and a `next_cursor`; each attempt has its own sequence. `GET /v1/jobs/{id}/events?after=0` pages lifecycle events by event ID. A log stream is capped at 5 MiB per attempt, with 16 KiB chunks and a bounded worker buffer. When the cap or buffer is reached, `logs_truncated` and a `LOG_TRUNCATED` event indicate missing tail output; execution continues. A sudden worker loss can also lose unacknowledged buffered output.

Run the repeatable retention command daily with the same database and artifact environment as the API:

```sh
PYTHONPATH=backend .venv/bin/python -m experiment_runner.retention --once
```

Published files and log payloads expire seven days after a terminal job; their hashes, states, and events remain for 30 days. Staged files are removed 24 hours after their attempt ends. The command marks files expired before deleting bytes and removes terminal job metadata after 30 days. Omitting `--once` runs the command once per day.

For PostgreSQL integration tests, create a disposable database named `experiment_test`, set `EXPERIMENT_RUNNER_TEST_DATABASE_URL` to its connection URL, and run `.venv/bin/python -m pytest`. The integration fixture truncates that database between tests. Set `EXPERIMENT_RUNNER_TEST_IMAGE_DIGEST` to the built image ID and ensure the Docker SDK can reach the daemon to include the real-container test. With the Compose database, the setup is:

```sh
docker compose exec -T postgres createdb -U experiment experiment_test
export EXPERIMENT_RUNNER_TEST_DATABASE_URL='postgresql+psycopg://experiment:experiment@127.0.0.1:55433/experiment_test'
export EXPERIMENT_RUNNER_TEST_IMAGE_DIGEST="$IMAGE_DIGEST"
.venv/bin/python -m pytest
```

Without these variables, the corresponding integration tests skip.
