"""Run the approved numeric_experiment v1 workload."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
from jsonschema import Draft202012Validator


DEFINITION_PATH = Path(__file__).with_name("definition.json")


def load_parameters(path: Path) -> dict[str, int]:
    definition = json.loads(DEFINITION_PATH.read_text(encoding="utf-8"))
    parameters = json.loads(path.read_text(encoding="utf-8"))
    validator = Draft202012Validator(definition["input_schema"])
    errors = sorted(validator.iter_errors(parameters), key=lambda error: str(error.path))
    if errors:
        raise ValueError("; ".join(error.message for error in errors))
    return parameters


def calculate(parameters: dict[str, int]) -> np.ndarray:
    rng = np.random.default_rng(parameters["seed"])
    values = rng.uniform(-1.0, 1.0, size=parameters["input_size"])
    for _ in range(parameters["iterations"]):
        values = 0.92 * values + 0.08 * np.roll(values, 1)
    return values


def write_results(parameters: dict[str, int], values: np.ndarray, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)

    csv_path = output_dir / "values.csv"
    with csv_path.open("w", encoding="utf-8", newline="\n") as output:
        output.write("index,value\n")
        for index, value in enumerate(values):
            output.write(f"{index},{float(value):.17g}\n")

    result = {
        "parameters": parameters,
        "metrics": {
            "mean": float(np.mean(values)),
            "stddev": float(np.std(values)),
            "minimum": float(np.min(values)),
            "maximum": float(np.max(values)),
            "l2_norm": float(np.linalg.norm(values)),
        },
    }
    definition = json.loads(DEFINITION_PATH.read_text(encoding="utf-8"))
    Draft202012Validator(definition["result_schema"]).validate(result)
    serialized = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
    (output_dir / "metrics.json").write_text(serialized + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parameters", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()

    try:
        parameters = load_parameters(args.parameters)
        values = calculate(parameters)
        write_results(parameters, values, args.output_dir)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"numeric_experiment: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
