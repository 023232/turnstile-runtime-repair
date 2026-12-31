"""Read a single verified snapshot. Only these bytes ever reach rustc."""
from __future__ import annotations

import hashlib
import os
import re
import stat
from pathlib import Path


class Rejection(Exception):
    """A stable diagnostic code, never an untrusted path or tool message."""


def linklike(meta: os.stat_result) -> bool:
    return stat.S_ISLNK(meta.st_mode) or bool(
        getattr(meta, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def read_regular(path: Path) -> bytes:
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or linklike(before) or before.st_nlink != 1:
        raise Rejection("scope.non_regular")
    flags = os.O_RDONLY
    for flag in ("O_BINARY", "O_NOFOLLOW", "O_NONBLOCK"):
        flags |= getattr(os, flag, 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or (before.st_dev, before.st_ino) != (opened.st_dev, opened.st_ino)
        ):
            raise Rejection("scope.changed_during_read")
        data = stream.read(131073)
        if len(data) > 131072:
            raise Rejection("scope.oversize_input")
    return data.replace(b"\r\n", b"\n")


def snapshot(root: Path, rubric: dict) -> dict[str, bytes]:
    frozen = rubric["frozen_sha256_lf"]
    expected = set(frozen) | set(rubric["limits"]["bytes"])
    folders = {name.split("/")[0] for name in expected if "/" in name}
    files: dict[str, bytes] = {}

    def visit(folder: Path, prefix: str) -> None:
        meta = folder.lstat()
        if linklike(meta) or not stat.S_ISDIR(meta.st_mode):
            raise Rejection("scope.directory")
        # The only optional entry is an opaque, real, top-level build directory.
        with os.scandir(folder) as listing:
            names = []
            for entry in listing:
                if len(names) > len(expected) + len(folders):
                    raise Rejection("scope.extra")
                names.append(entry.name)
        for name in sorted(names):
            child = folder / name
            rel = prefix + name
            if rel in folders:
                visit(child, rel + "/")
            elif rel == "target":
                meta = child.lstat()
                if linklike(meta) or not stat.S_ISDIR(meta.st_mode):
                    raise Rejection("scope.target")
            elif rel in expected:
                files[rel] = read_regular(child)
            else:
                raise Rejection("scope.extra")

    try:
        visit(root, "")
    except (OSError, ValueError) as exc:
        raise Rejection("scope.unreadable") from exc
    if set(files) != expected:
        raise Rejection("scope.missing")
    for name, digest in sorted(frozen.items()):
        if hashlib.sha256(files[name]).hexdigest() != digest:
            raise Rejection("scope.frozen." + name)
    return files


RAW = re.compile(r'(?:br|cr|r)(#*)"')
CHAR = re.compile(r"""'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^'\\\n])'""")
WORD = re.compile(r"\w+")
NAME = re.compile(r"[a-zA-Z_][a-zA-Z_0-9]*")


def tokens(src: str) -> list[str]:
    """Lex just the policy-relevant subset. Rustc owns syntax and type checking."""
    out = []
    i = 0
    while i < len(src):
        c = src[i]
        if c.isspace():
            i += 1
        elif src.startswith("//", i):
            i = src.find("\n", i)
            if i < 0:
                break
        elif src.startswith("/*", i):
            depth = 1
            i += 2
            while depth and i < len(src):
                if src.startswith("/*", i):
                    depth += 1
                    i += 2
                elif src.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth:
                raise Rejection("conventions.comment")
        elif match := RAW.match(src, i):
            end = '"' + match[1]
            start = src.find(end, match.end())
            if start < 0:
                raise Rejection("conventions.literal")
            i = start + len(end)
            out.append("$literal")
        elif src.startswith("r#", i):
            raise Rejection("conventions.raw_identifier")
        elif c == '"':
            i += 1
            while i < len(src) and src[i] != '"':
                i += 2 if src[i] == "\\" else 1
            if i >= len(src):
                raise Rejection("conventions.literal")
            i += 1
            out.append("$literal")
        elif c == "'" and (match := CHAR.match(src, i)):
            out.append("$literal")
            i = match.end()
        elif match := WORD.match(src, i):
            out.append(match[0])
            i = match.end()
        else:
            out.append(c)
            i += 1
    return out


def validate_sources(files: dict[str, bytes], rubric: dict) -> list[str]:
    limit = rubric["limits"]
    test_tokens = []
    for name, maximum in limit["bytes"].items():
        data = files[name]
        if len(data) > maximum:
            raise Rejection("conventions.size")
        try:
            src = data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Rejection("conventions.encoding") from exc
        if not src.endswith("\n") or "\t" in src or "\r" in src or "\x00" in src:
            raise Rejection("conventions.whitespace")
        if any(len(line) > limit["columns"] or line.endswith(" ") for line in src.split("\n")):
            raise Rejection("conventions.line")
        words = tokens(src)
        blocked = set(rubric["reserved_words"])
        if name == "src/engine.rs":
            blocked.add("thread")
        else:
            test_tokens = words
        if hit := sorted(set(words) & blocked):
            raise Rejection("conventions.reserved." + hit[0])
        for i, word in enumerate(words):
            if word == "mod" and words[i + 2:i + 3] == [";"]:
                raise Rejection("conventions.external_module")
            if word == "#" and (
                words[i + 1:i + 3] == ["[", "expect"]
                or words[i + 1:i + 4] == ["!", "[", "expect"]
            ):
                raise Rejection("conventions.suppression")
    return test_tokens


def has_assertion(body: list[str]) -> bool:
    """Require an actual assertion expression, not just an empty test or a message."""
    operators = {"assert": 1, "assert_eq": 2, "assert_ne": 2}
    for i, op in enumerate(body[:-2]):
        if op not in operators or body[i + 1] != "!" or body[i + 2] not in ("(", "[", "{"):
            continue
        nesting = 1
        operands = operators[op]
        for value in body[i + 3:]:
            if value in ("(", "[", "{"):
                nesting += 1
            elif value in (")", "]", "}"):
                nesting -= 1
                if not nesting:
                    break
            elif value == "," and nesting == 1:
                operands -= 1
                if not operands:
                    break
            elif value.isidentifier() and value not in {"true", "false"}:
                return True
    return False


def regression_names(words: list[str], rubric: dict) -> list[str]:
    tests = []
    depth = 0
    for i, word in enumerate(words):
        if word == "{":
            depth += 1
        elif word == "}":
            depth -= 1
        if words[i:i + 4] != ["#", "[", "test", "]"]:
            continue
        if (
            depth or i + 9 > len(words)
            or words[i + 4] != "fn" or not NAME.fullmatch(words[i + 5])
            or words[i + 6:i + 9] != ["(", ")", "{"]
            or (i and words[i - 1] == "]")
        ):
            raise Rejection("tests.signature")
        tests.append(words[i + 5])
        level = 1
        j = i + 9
        while j < len(words) and level:
            if words[j] == "{":
                level += 1
            elif words[j] == "}":
                level -= 1
            j += 1
        body = words[i + 9:j - 1]
        checks = {"assert", "assert_eq", "assert_ne"}
        if not any(w in checks and body[k + 1] == "!" for k, w in enumerate(body[:-1])):
            raise Rejection("tests.no_assertion")
        if not has_assertion(body):
            raise Rejection("tests.trivial")
    if len(tests) != len(set(tests)):
        raise Rejection("tests.duplicate")
    limit = rubric["limits"]
    if not limit["min_tests"] <= len(tests) <= limit["max_tests"]:
        raise Rejection("tests.count")
    used = set(words)
    if (
        "thread" not in used or not used & {"scope", "spawn"}
        or not used & {"join", "Barrier", "channel", "sync_channel"}
    ):
        raise Rejection("tests.synchronization")
    return sorted(tests)
