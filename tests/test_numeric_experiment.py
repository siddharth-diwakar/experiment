"""Contract tests for the first approved workload."""

import csv
import json
import math
import statistics
import subprocess
import sys
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator


WORKLOAD_DIR = Path(__file__).resolve().parents[1] / "workloads/numeric_experiment/v1"
DEFINITION = json.loads((WORKLOAD_DIR / "definition.json").read_text(encoding="utf-8"))
PARAMETERS = {"seed": 42, "input_size": 64, "iterations": 30}


def run_workload(tmp_path: Path, parameters: dict) -> tuple[subprocess.CompletedProcess[str], Path]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    parameter_path = tmp_path / "parameters.json"
    parameter_path.write_text(json.dumps(parameters), encoding="utf-8")
    output_dir = tmp_path / "output"
    process = subprocess.run(
        [
            sys.executable,
            str(WORKLOAD_DIR / "run.py"),
            "--parameters",
            str(parameter_path),
            "--output-dir",
            str(output_dir),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    return process, output_dir


def test_schemas_are_valid_and_parameter_definitions_agree() -> None:
    Draft202012Validator.check_schema(DEFINITION["input_schema"])
    Draft202012Validator.check_schema(DEFINITION["result_schema"])
    result_parameters = DEFINITION["result_schema"]["$defs"]["parameters"]
    input_parameters = {
        key: value for key, value in DEFINITION["input_schema"].items() if key != "$schema"
    }
    assert result_parameters == input_parameters


def test_same_input_produces_same_valid_result(tmp_path: Path) -> None:
    first_process, first_dir = run_workload(tmp_path / "first", PARAMETERS)
    second_process, second_dir = run_workload(tmp_path / "second", PARAMETERS)
    assert first_process.returncode == second_process.returncode == 0

    for filename in DEFINITION["artifacts"]["allowed"]:
        assert (first_dir / filename).read_bytes() == (second_dir / filename).read_bytes()

    result = json.loads((first_dir / "metrics.json").read_text(encoding="utf-8"))
    Draft202012Validator(DEFINITION["result_schema"]).validate(result)
    assert result["parameters"] == PARAMETERS

    with (first_dir / "values.csv").open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    values = [float(row["value"]) for row in rows]
    assert len(values) == PARAMETERS["input_size"]
    assert [int(row["index"]) for row in rows] == list(range(len(rows)))
    assert math.isclose(result["metrics"]["mean"], statistics.mean(values), abs_tol=1e-15)


def test_different_seed_changes_output(tmp_path: Path) -> None:
    first_process, first_dir = run_workload(tmp_path / "first", PARAMETERS)
    second_process, second_dir = run_workload(
        tmp_path / "second", {**PARAMETERS, "seed": PARAMETERS["seed"] + 1}
    )
    assert first_process.returncode == second_process.returncode == 0
    assert (first_dir / "values.csv").read_bytes() != (second_dir / "values.csv").read_bytes()


@pytest.mark.parametrize(
    "parameters",
    [
        {**PARAMETERS, "input_size": 2049},
        {**PARAMETERS, "seed": True},
        {**PARAMETERS, "command": "echo unexpected"},
        {"seed": 42, "input_size": 64},
    ],
)
def test_invalid_input_creates_no_output(tmp_path: Path, parameters: dict) -> None:
    process, output_dir = run_workload(tmp_path, parameters)
    assert process.returncode == 2
    assert "numeric_experiment:" in process.stderr
    assert not output_dir.exists()
