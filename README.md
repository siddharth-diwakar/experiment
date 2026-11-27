# Experiment Runner

Experiment Runner is a private platform for submitting approved Python experiments and retrieving their results. The reliability protocol and release scope are defined in [specs.md](specs.md). Work is divided into commit-sized parts in [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md).

## Current state

Part 1 provides the approved `numeric_experiment` v1 workload and its versioned input and result schemas. The API, database, worker supervisor, and web interface are planned in later parts. No job execution service is running yet.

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

The image can be built with `docker build -t experiment-runner/numeric-experiment:1 workloads/numeric_experiment/v1` when Docker is running. The operator registration step in a later part will record the built image's immutable digest; the tag is only a build label.
