# Experiment Runner

Experiment Runner is a private platform for submitting approved Python experiments and retrieving their results. The reliability protocol and release scope are defined in [specs.md](specs.md). Work is divided into commit-sized parts in [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md).

## Current state

Part 1 provides the approved `numeric_experiment` v1 workload and its versioned input and result schemas. Part 2 adds PostgreSQL migrations, immutable workload registration, validated and idempotent submissions, and job reads. Jobs remain queued until the host worker is added in Part 3. The API is currently for loopback development; pilot authentication comes later.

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

The script writes `metrics.json` and `values.csv`. It rejects invalid parameters before creating output files. The future worker will supply the same fixed command, a read-only parameters file, a dedicated output directory, and the limits in the workload definition.

The image can be built with `docker build -t experiment-runner/numeric-experiment:1 workloads/numeric_experiment/v1` when Docker is running. Registration records the local image ID (`sha256:…`) as the immutable execution reference; the tag is only a build label.

## Run the submission API locally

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

Run the API on loopback and submit a job:

```sh
.venv/bin/uvicorn --factory experiment_runner.api:create_app --app-dir backend --host 127.0.0.1 --port 8000
```

```sh
curl -X POST http://127.0.0.1:8000/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: first-run' \
  -d '{"workload":{"name":"numeric_experiment","version":"1"},"parameters":{"seed":42,"input_size":512,"iterations":100}}'
```

The response includes a stable job ID. Repeat the same request and key to retrieve it again. `GET /v1/jobs/{id}` and `GET /v1/jobs` read persisted jobs. Demo access uses one fixed identity and rejects non-loopback clients; it is disabled unless `EXPERIMENT_RUNNER_DEMO_MODE=true`.

For PostgreSQL integration tests, create a disposable database named `experiment_test`, set `EXPERIMENT_RUNNER_TEST_DATABASE_URL` to its connection URL, and run `.venv/bin/python -m pytest`. The integration fixture truncates that database between tests. Without this variable, those tests skip while the workload tests still run.
