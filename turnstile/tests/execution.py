"""Compile explicit Rust entry points and verify complete libtest transcripts."""
from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile

from source import Rejection


class Infrastructure(Exception):
    pass


END = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"(\d+) measured; (\d+) filtered out; finished in [0-9]+(?:\.[0-9]+)?s"
)


def listed(text: str, expected: list[str]) -> bool:
    lines = [line for line in text.splitlines() if line]
    summary = rf"{len(expected)} tests?, 0 benchmarks?"
    if not lines or not re.fullmatch(summary, lines[-1]):
        return False
    return sorted(lines[:-1]) == sorted(name + ": test" for name in expected)


def failed_cases(text: str, exit_code: int, names: list[str], total: int) -> list[str]:
    """Only ordinary test failures count. A crash is never a detected fault."""
    invalid = "incomplete_run"
    rows = [row for row in text.splitlines() if row]
    count = len(names)
    if (
        not count or len(set(names)) != count or len(rows) < count + 2
        or not re.fullmatch(rf"running {count} tests?", rows[0])
    ):
        raise Rejection(invalid)
    results = {}
    for row in rows[1:count + 1]:
        match = re.fullmatch(r"test ([A-Za-z0-9_:]+) \.\.\. (ok|FAILED)", row)
        if not match or match[1] in results:
            raise Rejection(invalid)
        results[match[1]] = match[2]
    if sorted(results) != sorted(names):
        raise Rejection(invalid)
    failed = sorted(name for name, status in results.items() if status == "FAILED")
    if exit_code != (101 if failed else 0):
        raise Rejection(invalid)
    summary = END.fullmatch(rows[-1])
    if not summary or summary[1] != ("FAILED" if failed else "ok"):
        raise Rejection(invalid)
    if tuple(map(int, summary.groups()[1:])) != (
        count - len(failed), len(failed), 0, 0, total - count
    ):
        raise Rejection(invalid)
    if failed:
        tail = rows[-len(failed) - 2:-1]
        if tail[0] != "failures:" or sorted(row.strip() for row in tail[1:]) != failed:
            raise Rejection(invalid)
    elif len(rows) != count + 2:
        raise Rejection(invalid)
    return failed


class Runner:
    """All child paths point into a fresh staging directory or the toolchain."""

    def __init__(self, root: Path, data: dict[str, bytes], trusted: Path):
        self.root = root
        self.out = root / "out"
        self.suffix = ".exe" if os.name == "nt" else ""
        executable = shutil.which(os.environ.get("RUSTC") or "rustc")
        if not executable:
            raise Infrastructure("missing_rustc")
        # Do not resolve a rustup proxy symlink to its multi-call binary.
        self.compiler = str(Path(executable).absolute())
        self.flags = ["--edition=2021", "-Funsafe_code", "-Dwarnings", "--color=never"]
        if os.name == "nt":
            linker = os.environ.get("CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER")
            if linker:
                self.flags.extend([
                    "-Clink-self-contained=yes", "-Clinker=" + str(Path(linker).absolute()),
                ])
        self.child = {}
        if os.name == "posix":
            self.child["start_new_session"] = True
        if sys.platform == "linux" and os.geteuid() == 0:
            self.child.update(user=65534, group=65534, extra_groups=[])
            root.chmod(0o755)
        home = root / "home"
        scratch = root / "tmp"
        for folder in (self.out, home, scratch):
            folder.mkdir(mode=0o700)
            if "user" in self.child:
                os.chown(folder, 65534, 65534)
        keep = {
            "PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC", "RUSTUP_HOME",
            "RUSTUP_TOOLCHAIN", "SDKROOT", "DEVELOPER_DIR", "MACOSX_DEPLOYMENT_TARGET",
            "DYLD_LIBRARY_PATH", "LD_LIBRARY_PATH", "LIBRARY_PATH",
            "LIB", "LIBPATH", "INCLUDE", "VCINSTALLDIR", "VCTOOLSINSTALLDIR",
            "WINDOWSSDKDIR", "WINDOWSSDKVERSION",
        }
        self.env = {k: v for k, v in os.environ.items() if k.upper() in keep}
        # Rustup normally derives its toolchain directory from the original
        # home. Resolve it before assigning a disposable home to the child.
        if "RUSTUP_HOME" not in self.env:
            default_rustup = Path.home() / ".rustup"
            if default_rustup.is_dir():
                self.env["RUSTUP_HOME"] = str(default_rustup.absolute())
        self.env.update(
            HOME=str(home), USERPROFILE=str(home), CARGO_HOME=str(home),
            TMPDIR=str(scratch), TEMP=str(scratch), TMP=str(scratch),
            CARGO_NET_OFFLINE="true", CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(self.out),
            RUST_BACKTRACE="0", LC_ALL="C", LANG="C",
        )
        for name in ("src/lib.rs", "tests/public.rs", "tests/regression.rs"):
            self.write(Path(name).name, data[name])
        for name in ("checks.rs", "model.rs"):
            self.write(name, (trusted / name).read_bytes())

    def write(self, name: str, data: bytes) -> None:
        dest = self.root / name
        dest.write_bytes(data)
        if "user" in self.child:
            dest.chmod(0o644)

    def command(self, argv: list[str], timeout: int) -> tuple[int, str]:
        with tempfile.TemporaryFile(dir=self.root) as output:
            proc = subprocess.Popen(
                argv, cwd=self.root, stdin=subprocess.DEVNULL, stdout=output,
                stderr=subprocess.DEVNULL, env=self.env, **self.child,
            )
            try:
                code = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                if os.name == "posix":
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                else:
                    proc.kill()
                proc.wait()
                raise Rejection("timeout") from exc
            output.seek(0)
            data = output.read(1048577)
            if len(data) > 1048576:
                raise Rejection("excessive_output")
            return code, data.decode("utf-8", errors="replace")

    def compile(self, args: list[str], label: str, trusted: bool = False) -> None:
        try:
            code, _ = self.command([self.compiler, *self.flags, *args], 45)
        except Rejection as exc:
            if trusted:
                raise Infrastructure("trusted_build") from exc
            raise
        if code:
            if trusted:
                raise Infrastructure("trusted_build")
            raise Rejection("compile." + label)

    def library(self, engine: bytes, trusted: bool) -> None:
        self.write("engine.rs", engine)
        self.compile([
            "--crate-name", "turnstile", "--crate-type", "lib",
            "lib.rs", "-o", str(self.out / "libturnstile.rlib"),
        ], "engine", trusted)

    def harness(self, name: str, trusted: bool = False) -> None:
        self.compile([
            "--test", name + ".rs", "--crate-name", name,
            "--extern", "turnstile=" + str(self.out / "libturnstile.rlib"),
            "-o", str(self.out / (name + self.suffix)),
        ], name, trusted)

    def probe(self, control: bytes) -> None:
        # Building an rlib alone cannot establish that the linker or loader works.
        self.library(control, trusted=True)
        self.write("probe.rs", (
            b"#[test] fn runtime_probe() {\n"
            b"    assert_eq!(turnstile::Runtime::new(0).stats().active, 0);\n"
            b"}\n"
        ))
        self.harness("probe", trusted=True)
        try:
            self.discover("probe", ["runtime_probe"])
            if self.run("probe", ["runtime_probe"]):
                raise Infrastructure("trusted_execution")
        except (Rejection, OSError) as exc:
            raise Infrastructure("trusted_execution") from exc

    def command_for(self, name: str) -> list[str]:
        return [str(self.out / (name + self.suffix)), "--format", "pretty", "--color", "never"]

    def discover(self, name: str, expected: list[str]) -> None:
        code, text = self.command([*self.command_for(name), "--list"], 10)
        if code or not listed(text, expected):
            raise Rejection("discovery")

    def run(self, name: str, expected: list[str], total: int | None = None) -> list[str]:
        args = [*self.command_for(name), "--test-threads=1"]
        if total is not None:
            args.extend(["--exact", *expected])
        code, text = self.command(args, 15)
        return failed_cases(text, code, expected, total if total is not None else len(expected))
