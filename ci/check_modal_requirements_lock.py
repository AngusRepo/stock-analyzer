#!/usr/bin/env python3
"""Fail-closed CI guard keeping ml-service/requirements.txt aligned with modal_lock.txt (board#774).

Checks (stdlib-only, zero exception list):
- Package names are PEP 503 normalized (case-insensitive, `[-_.]+` -> `-`, `[extras]` stripped).
- Exact `==` pins in requirements.txt must equal the locked version in modal_lock.txt.
- Range specifiers (`>=`, `<=`, `>`, `<`, `!=`, `~=`, `===`, `==X.*`, comma-separated sets)
  must contain the locked version under PEP 440 semantics.
- Every package in requirements.txt must exist in modal_lock.txt and carry a version specifier.
- Critical ABI-sensitive packages (`REQUIRED_EXACT_PINS`, currently `pyarrow` for numpy==1.26.4
  compatibility per board#760/board#774) must be explicitly pinned with `==`.

Output contract (matching ci/check_repo_hygiene.py):
- stdout: one stable failure ID per line (sorted, no line numbers)
- stderr: human-readable summary
- exit 0 on pass, exit 1 on findings

Usage:
  python3 ci/check_modal_requirements_lock.py [ml-service/requirements.txt] [scripts/r33_colab/env/lock/modal_lock.txt]
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REQUIREMENTS = ROOT / "ml-service" / "requirements.txt"
DEFAULT_LOCK = ROOT / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt"

# Packages that MUST be explicitly exact-pinned (`==`) in ml-service/requirements.txt.
# Arrow >=26 requires NumPy 2 and breaks NeuralForecast under numpy==1.26.4 (board#760, board#774).
REQUIRED_EXACT_PINS: frozenset[str] = frozenset({"pyarrow"})

_PEP503_RE = re.compile(r"[-_.]+")
_LOCK_PIN_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*==\s*([A-Za-z0-9.+!_-]+)$")
_REQ_LINE_RE = re.compile(
    r"^(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)"
    r"(?:\s*\[(?P<extras>[^\]]*)\])?"
    r"\s*(?P<spec>.*)$"
)
_SPEC_CLAUSE_RE = re.compile(r"^(===|==|~=|!=|<=|>=|<|>)\s*([A-Za-z0-9.+!*_-]+)$")

# PEP 440 version grammar (normalized subset + standard aliases).
_PEP440_RE = re.compile(
    r"^v?"
    r"(?:(?P<epoch>[0-9]+)!)?"
    r"(?P<release>[0-9]+(?:\.[0-9]+)*)"
    r"(?P<pre>[-_.]?(?P<pre_l>a|alpha|b|beta|c|rc|pre|preview)[-_.]?(?P<pre_n>[0-9]+)?)?"
    r"(?P<post>(?:-(?P<post_n1>[0-9]+))|(?:[-_.]?(?P<post_l>post|rev|r)[-_.]?(?P<post_n2>[0-9]+)?))?"
    r"(?P<dev>[-_.]?(?P<dev_l>dev)[-_.]?(?P<dev_n>[0-9]+)?)?"
    r"(?:\+(?P<local>[A-Za-z0-9]+(?:[-_.][A-Za-z0-9]+)*))?$",
    re.IGNORECASE,
)

_PRE_MAP = {
    "a": "a",
    "alpha": "a",
    "b": "b",
    "beta": "b",
    "c": "rc",
    "rc": "rc",
    "pre": "rc",
    "preview": "rc",
}
_PRE_RANK = {"a": 0, "b": 1, "rc": 2}


def normalize_name(name: str) -> str:
    """PEP 503 canonical distribution name."""
    cleaned = name.strip()
    if not cleaned:
        raise ValueError("empty_package_name")
    return _PEP503_RE.sub("-", cleaned).lower()


@dataclass(frozen=True)
class Pep440Version:
    raw: str
    epoch: int
    release: tuple[int, ...]
    pre: tuple[str, int] | None
    post: int | None
    dev: int | None
    local: tuple[tuple[int, int | str], ...] | None

    @classmethod
    def parse(cls, raw: str) -> "Pep440Version":
        text = raw.strip()
        m = _PEP440_RE.fullmatch(text)
        if not m:
            raise ValueError(f"invalid_pep440_version:{raw!r}")
        epoch = int(m.group("epoch") or 0)
        release = tuple(int(p) for p in m.group("release").split("."))
        pre: tuple[str, int] | None = None
        if m.group("pre_l") is not None:
            pre_label = _PRE_MAP[m.group("pre_l").lower()]
            pre_num = int(m.group("pre_n") or 0)
            pre = (pre_label, pre_num)
        post: int | None = None
        if m.group("post_n1") is not None:
            post = int(m.group("post_n1"))
        elif m.group("post_l") is not None:
            post = int(m.group("post_n2") or 0)
        dev: int | None = None
        if m.group("dev_l") is not None:
            dev = int(m.group("dev_n") or 0)
        local: tuple[tuple[int, int | str], ...] | None = None
        if m.group("local") is not None:
            parts: list[tuple[int, int | str]] = []
            for seg in re.split(r"[-_.]", m.group("local").lower()):
                if seg.isdigit():
                    parts.append((1, int(seg)))
                else:
                    parts.append((0, seg))
            local = tuple(parts)
        return cls(
            raw=text,
            epoch=epoch,
            release=release,
            pre=pre,
            post=post,
            dev=dev,
            local=local,
        )

    @property
    def release_trimmed(self) -> tuple[int, ...]:
        rel = list(self.release)
        while len(rel) > 1 and rel[-1] == 0:
            rel.pop()
        return tuple(rel)

    def _cmp_key(self, *, include_local: bool = True) -> tuple:
        # Ordering per PEP 440 (matches packaging.version._cmpkey):
        # dev-only (no pre, no post) sorts BEFORE pre-releases.
        if self.pre is None and self.post is None and self.dev is not None:
            pre_key = (-1, -1)
        elif self.pre is None:
            pre_key = (1, 0)
        else:
            pre_key = (0, _PRE_RANK[self.pre[0]], self.pre[1])

        post_key = (-1, 0) if self.post is None else (1, self.post)
        dev_key = (1, 0) if self.dev is None else (0, self.dev)
        if include_local and self.local is not None:
            local_key: tuple = (1, self.local)
        else:
            local_key = (0, ())
        return (self.epoch, self.release_trimmed, pre_key, post_key, dev_key, local_key)

    def public_version(self) -> "Pep440Version":
        if self.local is None:
            return self
        return Pep440Version(
            raw=self.raw.split("+", 1)[0],
            epoch=self.epoch,
            release=self.release,
            pre=self.pre,
            post=self.post,
            dev=self.dev,
            local=None,
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Pep440Version):
            return NotImplemented
        return self._cmp_key() == other._cmp_key()

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Pep440Version):
            return NotImplemented
        return self._cmp_key() < other._cmp_key()

    def __le__(self, other: object) -> bool:
        if not isinstance(other, Pep440Version):
            return NotImplemented
        return self._cmp_key() <= other._cmp_key()

    def __gt__(self, other: object) -> bool:
        if not isinstance(other, Pep440Version):
            return NotImplemented
        return self._cmp_key() > other._cmp_key()

    def __ge__(self, other: object) -> bool:
        if not isinstance(other, Pep440Version):
            return NotImplemented
        return self._cmp_key() >= other._cmp_key()


def _release_prefix_matches(candidate: Pep440Version, prefix: tuple[int, ...], epoch: int) -> bool:
    if candidate.epoch != epoch:
        return False
    padded = candidate.release + (0,) * max(0, len(prefix) - len(candidate.release))
    return padded[: len(prefix)] == prefix


def _clause_matches(candidate: Pep440Version, op: str, spec_ver_raw: str) -> bool:
    if op == "===":
        return candidate.raw.lower() == spec_ver_raw.lower()

    if spec_ver_raw.endswith(".*"):
        if op not in ("==", "!="):
            raise ValueError(f"wildcard_unsupported_for_operator:{op}{spec_ver_raw}")
        base_raw = spec_ver_raw[:-2]
        base = Pep440Version.parse(base_raw)
        if base.pre is not None or base.post is not None or base.dev is not None or base.local is not None:
            raise ValueError(f"invalid_wildcard_specifier:{op}{spec_ver_raw}")
        matched = _release_prefix_matches(candidate, base.release, base.epoch)
        return matched if op == "==" else not matched

    spec_v = Pep440Version.parse(spec_ver_raw)
    # PEP 440: when specifier has no local segment, ignore candidate's local segment.
    cand = candidate.public_version() if spec_v.local is None else candidate

    if op == "==":
        return cand == spec_v
    if op == "!=":
        return cand != spec_v
    if op == ">=":
        return cand >= spec_v
    if op == "<=":
        return cand <= spec_v
    if op == ">":
        return cand > spec_v
    if op == "<":
        return cand < spec_v
    if op == "~=":
        if len(spec_v.release) < 2:
            raise ValueError(f"compatible_release_requires_two_segments:{op}{spec_ver_raw}")
        prefix = spec_v.release[:-1]
        return cand >= spec_v and _release_prefix_matches(cand, prefix, spec_v.epoch)
    raise ValueError(f"unsupported_operator:{op}")


@dataclass(frozen=True)
class RequirementEntry:
    canonical_name: str
    raw_name: str
    extras: tuple[str, ...]
    clauses: tuple[tuple[str, str], ...]
    raw_spec: str

    @property
    def is_exact_pin(self) -> bool:
        return (
            len(self.clauses) == 1
            and self.clauses[0][0] == "=="
            and not self.clauses[0][1].endswith(".*")
        )


def parse_lock_text(text: str) -> tuple[dict[str, str], list[str]]:
    packages: dict[str, str] = {}
    errors: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        m = _LOCK_PIN_RE.fullmatch(line)
        if not m:
            errors.append(f"malformed_lock_line:{line}")
            continue
        canon = normalize_name(m.group(1))
        ver = m.group(2)
        try:
            Pep440Version.parse(ver)
        except ValueError:
            errors.append(f"invalid_lock_version:{canon}:{ver}")
            continue
        if canon in packages:
            errors.append(f"duplicate_lock_package:{canon}")
            continue
        packages[canon] = ver
    if not packages and not errors:
        errors.append("empty_lock_file")
    return packages, errors


def parse_requirements_text(text: str) -> tuple[dict[str, RequirementEntry], list[str]]:
    logical_lines: list[str] = []
    buf = ""
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            if buf:
                logical_lines.append(buf)
                buf = ""
            continue
        if line.endswith("\\"):
            buf = (buf + " " + line[:-1].strip()).strip()
        else:
            buf = (buf + " " + line).strip()
            logical_lines.append(buf)
            buf = ""
    if buf:
        logical_lines.append(buf)

    entries: dict[str, RequirementEntry] = {}
    errors: list[str] = []
    for line in logical_lines:
        if line.startswith("-"):
            errors.append(f"unsupported_requirement_directive:{line}")
            continue
        req_part = line.split(";", 1)[0].strip()
        m = _REQ_LINE_RE.fullmatch(req_part)
        if not m:
            errors.append(f"malformed_requirement_line:{req_part}")
            continue
        raw_name = m.group("name")
        canon = normalize_name(raw_name)
        raw_extras = m.group("extras") or ""
        extras = tuple(
            normalize_name(ex) for ex in raw_extras.split(",") if ex.strip()
        )
        spec_str = m.group("spec").strip()
        clauses: list[tuple[str, str]] = []
        if spec_str:
            clause_ok = True
            for raw_clause in spec_str.split(","):
                clause = raw_clause.strip()
                if not clause:
                    errors.append(f"malformed_specifier:{canon}:{spec_str}")
                    clause_ok = False
                    break
                cm = _SPEC_CLAUSE_RE.fullmatch(clause)
                if not cm:
                    errors.append(f"malformed_specifier:{canon}:{clause}")
                    clause_ok = False
                    break
                op, ver_str = cm.group(1), cm.group(2)
                # Validate syntax upfront so malformed versions fail closed even if package is missing.
                try:
                    if op != "===":
                        if ver_str.endswith(".*"):
                            if op not in ("==", "!="):
                                raise ValueError("wildcard_op")
                            base = Pep440Version.parse(ver_str[:-2])
                            if any(x is not None for x in (base.pre, base.post, base.dev, base.local)):
                                raise ValueError("wildcard_suffix")
                        else:
                            v = Pep440Version.parse(ver_str)
                            if op == "~=" and len(v.release) < 2:
                                raise ValueError("tilde_segments")
                except ValueError:
                    errors.append(f"malformed_specifier:{canon}:{clause}")
                    clause_ok = False
                    break
                clauses.append((op, ver_str))
            if not clause_ok:
                continue
        if canon in entries:
            errors.append(f"duplicate_requirement:{canon}")
            continue
        entries[canon] = RequirementEntry(
            canonical_name=canon,
            raw_name=raw_name,
            extras=extras,
            clauses=tuple(clauses),
            raw_spec=spec_str,
        )
    if not entries and not errors:
        errors.append("empty_requirements_file")
    return entries, errors


def check_requirements_against_lock(
    requirements_text: str,
    lock_text: str,
    *,
    required_exact_pins: frozenset[str] = REQUIRED_EXACT_PINS,
) -> list[str]:
    """Compare requirements text against modal_lock text; return sorted failure IDs."""
    reqs, req_errors = parse_requirements_text(requirements_text)
    lock_pkgs, lock_errors = parse_lock_text(lock_text)
    errors: list[str] = list(req_errors) + list(lock_errors)

    for pkg in sorted(required_exact_pins):
        canon_pkg = normalize_name(pkg)
        if canon_pkg not in reqs:
            errors.append(f"required_exact_pin_missing:{canon_pkg}")

    for canon, entry in sorted(reqs.items()):
        if not entry.clauses:
            errors.append(f"missing_version_specifier:{canon}")
            continue
        if canon in required_exact_pins and not entry.is_exact_pin:
            errors.append(f"required_exact_pin_not_exact:{canon}:{entry.raw_spec}")
            continue
        if canon not in lock_pkgs:
            errors.append(f"missing_in_lock:{canon}:{entry.raw_spec}")
            continue
        lock_ver_str = lock_pkgs[canon]
        lock_ver = Pep440Version.parse(lock_ver_str)
        if entry.is_exact_pin:
            op, pin_ver = entry.clauses[0]
            if not _clause_matches(lock_ver, op, pin_ver):
                errors.append(
                    f"version_mismatch:{canon}:req={pin_ver}:lock={lock_ver_str}"
                )
        else:
            failed = [
                f"{op}{ver}"
                for op, ver in entry.clauses
                if not _clause_matches(lock_ver, op, ver)
            ]
            if failed:
                errors.append(
                    f"range_mismatch:{canon}:req={','.join(failed)}:lock={lock_ver_str}"
                )

    return sorted(set(errors))


def check_files(
    requirements_path: Path = DEFAULT_REQUIREMENTS,
    lock_path: Path = DEFAULT_LOCK,
    *,
    required_exact_pins: frozenset[str] = REQUIRED_EXACT_PINS,
) -> list[str]:
    rpath = Path(requirements_path)
    lpath = Path(lock_path)
    missing: list[str] = []
    if not rpath.is_file():
        missing.append(f"requirements_file_missing:{rpath.name}")
    if not lpath.is_file():
        missing.append(f"lock_file_missing:{lpath.name}")
    if missing:
        return sorted(missing)
    return check_requirements_against_lock(
        rpath.read_text(encoding="utf-8"),
        lpath.read_text(encoding="utf-8"),
        required_exact_pins=required_exact_pins,
    )


def main(argv: list[str] | None = None) -> int:
    args = list(argv) if argv is not None else sys.argv[1:]
    req_path = Path(args[0]) if len(args) >= 1 else DEFAULT_REQUIREMENTS
    lock_path = Path(args[1]) if len(args) >= 2 else DEFAULT_LOCK
    errors = check_files(req_path, lock_path)
    if errors:
        for err in errors:
            print(err)
        print(
            f"modal_requirements_lock: {len(errors)} drift/contract finding(s) "
            f"({req_path.name} vs {lock_path.name})",
            file=sys.stderr,
        )
        return 1
    reqs, _ = parse_requirements_text(req_path.read_text(encoding="utf-8"))
    print(
        f"modal_requirements_lock: ok ({len(reqs)} requirements match {lock_path.name})",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
