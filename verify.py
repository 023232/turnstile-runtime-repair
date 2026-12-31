"""Replay this edition of Turnstile in a scratch directory. Standard library only."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parent
TASK = ROOT / "turnstile"
START = TASK / "environment" / "project"
SOLUTION = TASK / "solution" / "overlay"
TRIAL = TASK / "trial"
EVIDENCE = ROOT / "evidence"
INDEX = EVIDENCE / "files.json"
EDITABLE = {"src/engine.rs", "tests/regression.rs"}
CASES = ("starter", "reference", "trial", "scope", "empty", "gap", "edge")
THRESHOLD = 92


class Mismatch(Exception):
    """A checked invariant did not hold."""


def require(ok, field):
    if not ok:
        raise Mismatch(field)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def stable(data):
    return json.dumps(data, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def files(directory):
    # The release root may have local Git metadata. Never follow links.
    pending = [directory]
    found = {}
    while pending:
        root = pending.pop()
        for path in sorted(root.iterdir()):
            if root == ROOT and path.name == ".git":
                continue
            meta = path.lstat()
            name = path.relative_to(directory).as_posix()
            require(not stat.S_ISLNK(meta.st_mode) and
                    not (getattr(meta, "st_file_attributes", 0) & 0x400), "link " + name)
            if stat.S_ISDIR(meta.st_mode):
                pending.append(path)
                continue
            require(stat.S_ISREG(meta.st_mode) and meta.st_size <= 4_194_304, "file " + name)
            if path != INDEX:
                found[name] = sha(path.read_bytes())
    return found


def grade_summary(report):
    return dict(score=report["score"], accepted=report["accepted"], blockers=report["blockers"],
                digest=sha(stable(report).encode("ascii")))


def check_release():
    got = files(ROOT)
    want = read(INDEX)
    changed = sorted(k for k in got.keys() | want.keys() if got.get(k) != want.get(k))
    require(not changed, "inventory " + " ".join(changed[:4]))
    require((TASK / "instruction.md").read_bytes() == (START / "instruction.md").read_bytes(),
            "prompt copy")
    require(files(SOLUTION).keys() == EDITABLE, "patch coverage")
    info = read(TRIAL / "provenance.json")
    base, attempt = files(START), files(TRIAL / "workspace")
    require(base.keys() == attempt.keys(), "trial paths")
    require(info["starter_files"] == base and info["workspace_files"] == attempt, "trial bytes")
    diff = {k for k, value in base.items() if value != attempt[k]}
    require(diff <= EDITABLE and sorted(diff) == info["edited"], "trial scope")
    require(sha((TRIAL / "response.txt").read_bytes()) == info["reply_sha256"], "trial response")
    reports = {}
    for label in CASES:
        report = read(EVIDENCE / "grades" / (label + ".json"))
        require(type(report["score"]) is int and 0 <= report["score"] <= 100, label + " score")
        require(isinstance(report["groups"], dict) and isinstance(report["blockers"], list), label)
        eligible = report["score"] >= THRESHOLD and not report["blockers"]
        require(report["accepted"] is eligible, label + " decision")
        if label == "reference":
            require(eligible and report["score"] == 100, "reference score")
        elif label == "edge":
            require(eligible and report["score"] == THRESHOLD, "threshold sample")
        elif label != "trial":
            require(not eligible and report["blockers"], label + " rejection")
        if label == "gap":
            require(report["score"] >= THRESHOLD, "high-scoring negative")
        reports[label] = grade_summary(report)
    harbor = read(EVIDENCE / "harbor.json")
    require(harbor["lint"] == [] and [x["case"] for x in harbor["runs"]] == list(CASES), "Harbor coverage")
    for result in harbor["runs"]:
        label = result["case"]
        record = reports[label]
        require(result["summary"] == record and result["reward"] == int(record["accepted"]),
                "Harbor result " + label)
        require(result["artifacts_match"] is True, label + " Harbor worktree")
        with tempfile.TemporaryDirectory(prefix="f") as d:
            dest = Path(d) / "w"
            workspace(label, dest)
            require(result["artifact_index_sha256"] == sha(stable(files(dest)).encode()),
                    label + " artifact digest")
    for field, folder in (("environment", TASK / "environment"), ("verifier", TASK / "tests"),
                          ("solution", TASK / "solution")):
        require(sha(stable(files(folder)).encode()) == harbor[field + "_sha256"], "Harbor " + field)
    return {"files": len(got), "index_sha256": sha(INDEX.read_bytes()), "archived": reports}


def workspace(case, to):
    if case == "trial":
        shutil.copytree(TRIAL / "workspace", to)
        return
    shutil.copytree(START, to)
    if case == "starter":
        return
    for rel in sorted(EDITABLE):
        shutil.copyfile(SOLUTION / rel, to / rel)
    if case == "scope":
        with (to / "Cargo.toml").open("ab") as f:
            f.write(b"\n# extra local setting\n")
    elif case == "empty":
        shutil.copyfile(START / "tests/regression.rs", to / "tests/regression.rs")
    elif case in ("gap", "edge"):
        shutil.copyfile(ROOT / "lab" / (case + ".rs"), to / "tests/regression.rs")


def invoke(cmd, env, cwd, label, expected=0, timeout=240):
    p = subprocess.run(cmd, stdin=subprocess.DEVNULL, cwd=cwd, env=env, timeout=timeout,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    if p.returncode != expected:
        raise Mismatch(f"{label} exit={p.returncode}, expected={expected}")
    return p.stdout.decode("utf-8", errors="strict").replace("\r\n", "\n")


def grade(label, parent, records=None):
    submission = parent / "w"
    log = parent / "l"
    workspace(label, submission)
    before = files(submission)
    archived = read(EVIDENCE / "grades" / (label + ".json"))
    cmd = [sys.executable, "-I", "-B", "-X", "utf8", str(TASK / "tests/grade.py"),
           str(submission), str(log)]
    raw = invoke(cmd, None, parent, "grade " + label,
                 expected=0 if archived["accepted"] else 1, timeout=600)
    report = read(log / "report.json")
    require(stable(json.loads(raw)) == stable(report), label + " stdout")
    if records:
        with (records / (label + ".json")).open("xb") as f:
            f.write((stable(report) + "\n").encode("ascii"))
    require(stable(report) == stable(archived), label + " report differs")
    reward = (log / "reward.txt").read_text(encoding="ascii")
    require(reward == ("1\n" if report["accepted"] else "0\n"), label + " reward")
    require(before == files(submission), label + " grader changed submission")
    return grade_summary(report)


def cargo_env(base):
    env = os.environ.copy()
    env.update(CARGO_NET_OFFLINE="true", CARGO_INCREMENTAL="0", CARGO_TERM_COLOR="never",
               CARGO_TARGET_DIR=str(base / "t"), CARGO_BUILD_JOBS="1", RUST_TEST_THREADS="1",
               CARGO_HOME=str(base / "ch"))
    env["RUSTFLAGS"] = (env.get("RUSTFLAGS", "") + " -Funsafe_code -Dwarnings").strip()
    return env


def cargo(cwd, env, action, *options, expected=0):
    tool = env.get("CARGO") or shutil.which("cargo")
    require(tool, "cargo unavailable")
    manifest = cwd / "Cargo.toml"
    args = [tool, action, "--manifest-path", str(manifest), "--offline", "--locked", "--quiet", *options]
    # On workstations, avoid inheriting .cargo/config from parent directories.
    start = cwd
    for folder in (cwd, *cwd.parents):
        if any((folder / ".cargo" / name).is_file() for name in ("config", "config.toml")):
            require(folder.parent != folder, "global cargo configuration")
            start = folder.parent
    return invoke(args, env, start, "cargo " + action, expected=expected)


def tests(work, env, options=(), broken=0):
    out = cargo(work, env, "test", "--no-fail-fast", *options, expected=101 if broken else 0)
    rows = re.findall(r"(?m)^test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored;", out)
    require(rows, "missing cargo test output")
    good, bad, skipped = [sum(map(int, column)) for column in zip(*rows)]
    require(good > 0 and bad == broken and skipped == 0, "unexpected test counts")
    return dict(passed=good, failed=bad)


def observe(case, base):
    work = base / "a"
    workspace(case, work)
    env = cargo_env(base)
    cargo(work, env, "build")
    reference = case == "reference"
    counts = tests(work, env, broken=0 if reference else 3)
    lines = cargo(work, env, "run", "--example", "inbox").splitlines()
    require(lines == (["1 Some(Pending) active=1 ready=1", "2 Some(Ready) active=0 ready=0"]
                      if reference else ["1 Some(Pending) active=1 ready=0", "2 None active=1 ready=0"]),
            "wake trace")
    output = dict(tests=counts, inbox=lines)
    use_trace = True
    if use_trace:
        shutil.copyfile(ROOT / "lab/trace.rs", work / "examples/trace.rs")
        trace = cargo(work, env, "run", "--release", "--example", "trace")
        expected = (EVIDENCE / (case + ".txt")).read_text(encoding="utf-8")
        require(trace == expected, case + " trace")
        output.update(trace_sha256=sha(trace.encode()), trace_rows=len(trace.splitlines()))
    if reference:
        shutil.copyfile(ROOT / "lab/stress.rs", work / "examples/stress.rs")
        workload = cargo(work, env, "run", "--release", "--example", "stress").strip()
        require(re.fullmatch(r"[a-z0-9_= ]+", workload), "unexpected stress output")
        output.update(stress=workload)
    return output


def replay(names, full, records=None):
    receipt = check_release()
    if records:
        records = records.resolve()
        require(records != ROOT and ROOT not in records.parents, "records must be outside the task")
        records.mkdir()
    receipt.update(task=TASK.name, grades={}, observations={})
    for label in names:
        with tempfile.TemporaryDirectory(prefix="g") as d:
            receipt["grades"][label] = grade(label, Path(d).resolve(), records)
    if full:
        for case in ("starter", "reference"):
            with tempfile.TemporaryDirectory(prefix="e") as d:
                receipt["observations"][case] = observe(case, Path(d).resolve())
        fixed = read(EVIDENCE / "observations.json")
        fresh = json.loads(stable(receipt["observations"]))
        for item in fresh.values():
            item.pop("median_us", None)
        require(stable(fresh) == stable(fixed), "public checks or examples")
        require(check_release() == {k: receipt[k] for k in ("files", "index_sha256", "archived")},
                "release modified during verification")
    receipt.update(verified=True, full=full)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--case", choices=CASES, help="replay a single labeled submission")
    group.add_argument("--full", action="store_true", help="replay all grades, tests and traces")
    parser.add_argument("--records", type=Path, help="write canonical reports to a new directory outside this release")
    args = parser.parse_args()
    selected = CASES if args.full else [args.case] if args.case else []
    try:
        print(stable(replay(selected, args.full, args.records)))
    except (Mismatch, OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        reason = str(exc) if isinstance(exc, Mismatch) else type(exc).__name__
        print(stable({"verified": False, "reason": reason}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
