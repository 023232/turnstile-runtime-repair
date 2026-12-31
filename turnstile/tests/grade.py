"""Offline grader. Run with python3 -I -B in the isolated verifier."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))

from execution import Infrastructure, Runner
from source import Rejection, regression_names, snapshot, validate_sources
from variants import generate


HERE = Path(__file__).resolve().parent


def empty_report() -> dict:
    return {
        "score": 0, "accepted": False, "blockers": [],
        "groups": {
            "scope": {"score": 0},
            "conventions": {"score": 0},
            "code_quality": {"score": 0, "cases": {}},
            "test_quality": {"score": 0},
        },
    }


def functional(runner: Runner, rules: dict, report: dict) -> None:
    code = report["groups"]["code_quality"]
    suites = {
        group: [group + "::" + name for name in names]
        for group, names in rules["groups"].items()
    }
    all_names = [name for tests in suites.values() for name in tests]
    runner.discover("checks", all_names)
    for group, names in sorted(suites.items()):
        try:
            failures = runner.run("checks", names, len(all_names))
        except Rejection as exc:
            raise Rejection(f"code.{group}.{exc}") from exc
        row = {"passed": len(names) - len(failures), "total": len(names)}
        if failures:
            row["failed"] = [name.split("::")[1] for name in failures[:3]]
            report["blockers"].append("code." + group)
        else:
            code["score"] += rules["points"]["per_group"]
        code["cases"][group] = row


def regression(
    runner: Runner, rules: dict, report: dict, words: list[str], control: bytes,
) -> None:
    result = report["groups"]["test_quality"]
    names = regression_names(words, rules)
    result["count"] = len(names)
    starter = (HERE / "data" / "starter.rs").read_bytes()
    variants = generate(control)
    if sorted(variants) != sorted(rules["variants"]):
        raise Infrastructure("variant_manifest")

    def exercise(label: str, engine: bytes | None = None) -> list[str]:
        try:
            if engine is not None:
                runner.library(engine, trusted=True)
                runner.harness("regression")
            runner.discover("regression", names)
            return runner.run("regression", names)
        except Rejection as exc:
            raise Rejection(f"tests.{label}.{exc}") from exc

    for label, engine in (("submission", None), ("control", control), ("starter", starter)):
        failures = exercise(label, engine)
        result[label + "_failures"] = len(failures)
        if label != "starter" and failures:
            result["failed"] = failures[:3]
            raise Rejection("tests." + label)
        if label == "starter" and not failures:
            raise Rejection("tests.starter_not_detected")
    result["score"] = rules["points"]["test_base"]

    # No partial mutation credit if any run is missing, invalid or incomplete.
    detected = {}
    for label, source in variants.items():
        failures = exercise(label, source)
        if failures:
            detected[label] = failures[0]
    result["detected"] = detected
    result["survived"] = sorted(set(variants) - set(detected))
    result["score"] += len(detected) * rules["points"]["per_detection"]
    if len(detected) < rules["limits"]["min_detections"]:
        report["blockers"].append("tests.detections")
    for family in sorted({label.split(".")[0] for label in variants}):
        hits = sum(label.startswith(family + ".") for label in detected)
        if hits < rules["limits"]["per_family"]:
            report["blockers"].append("tests.family." + family)


def grade(folder: Path, rules: dict) -> dict:
    report = empty_report()
    points = rules["points"]
    groups = report["groups"]
    try:
        files = snapshot(folder, rules)
        groups["scope"]["score"] = points["scope"]
        words = validate_sources(files, rules)
        groups["conventions"]["score"] = points["format"]
        control = (HERE / "data" / "control.rs").read_bytes()
        with tempfile.TemporaryDirectory(prefix="turn-") as temp:
            runner = Runner(Path(temp).absolute(), files, HERE)
            # Probe the toolchain separately so its failure cannot look like
            # an ordinary rejected submission.
            runner.probe(control)
            runner.library(files["src/engine.rs"], trusted=False)
            runner.harness("checks")
            runner.harness("regression")
            groups["conventions"]["score"] += points["build"]
            functional(runner, rules, report)
            regression(runner, rules, report, words, control)
    except Rejection as exc:
        report["blockers"].append(str(exc))
    report["score"] = sum(group["score"] for group in groups.values())
    if report["score"] < rules["pass_score"]:
        report["blockers"].append("score.threshold")
    report["blockers"] = sorted(set(report["blockers"]))
    report["accepted"] = not report["blockers"]
    return report


def publish(output: Path, report: dict) -> None:
    output.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
    reward = b"1\n" if report["accepted"] else b"0\n"
    for name, content in (("report.json", data), ("reward.txt", reward)):
        with tempfile.NamedTemporaryFile(dir=output, delete=False) as stream:
            stream.write(content)
            path = stream.name
        if os.name == "posix":
            os.chmod(path, 0o644)
        os.replace(path, output / name)
    sys.stdout.buffer.write(data)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("logs", type=Path)
    parser.add_argument("--harbor", action="store_true")
    args = parser.parse_args()
    status = 2
    try:
        rules = json.loads((HERE / "rubric.json").read_bytes())
        report = grade(args.folder.absolute(), rules)
        status = 0 if args.harbor or report["accepted"] else 1
    except Infrastructure as exc:
        report = empty_report()
        report["blockers"] = ["infrastructure." + str(exc)]
    except Exception:
        report = empty_report()
        report["blockers"] = ["infrastructure.verifier"]
    try:
        publish(args.logs, report)
    except OSError:
        print("Cannot write verifier output.", file=sys.stderr)
        return 2
    return status


if __name__ == "__main__":
    raise SystemExit(main())
