#!/usr/bin/env python3
"""Path-based selection for integration test tiers."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import fnmatch
import sys

TIER_PATTERNS: dict[str, tuple[str, ...]] = {
    "fabric-kafka": (
        "extensions/fabric/**",
        "extensions/kafka/**",
        "extensions/persistence/**",
        "include/hgraph/runtime/**",
        "include/hgraph/types/**",
        "src/hgraph/runtime/**",
        "src/hgraph/types/**",
        "tools/ci_path_gate.py",
        ".github/workflows/native-cpp.yml",
    ),
    "kafka": (
        "extensions/kafka/**",
        "include/hgraph/runtime/**",
        "include/hgraph/types/**",
        "python/hgraph/adaptors/kafka/**",
        "src/hgraph/runtime/**",
        "src/hgraph/types/**",
        "pyproject.toml",
        "tools/build_extension_wheel.py",
        "tools/ci_path_gate.py",
        ".github/workflows/build-extension-wheel.yml",
        ".github/workflows/release-extension-wheels.yml",
        ".github/workflows/release-wheels.yml",
        ".github/workflows/test-kafka-integration.yml",
        ".github/workflows/test-platform-wheel.yml",
    ),
}


def _normalize(path: str) -> str:
    normalized = path.strip().replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def _matches(path: str, pattern: str) -> bool:
    normalized = _normalize(path)
    if not normalized:
        return False
    if pattern.endswith("/**"):
        prefix = pattern[:-3]
        return normalized == prefix or normalized.startswith(prefix + "/")
    return fnmatch.fnmatchcase(normalized, pattern)


def should_run(
    tier: str,
    changed_paths: Iterable[str],
    *,
    event_name: str = "pull_request",
    truncated: bool = False,
) -> bool:
    """Return True when the named integration tier should run."""
    try:
        patterns = TIER_PATTERNS[tier]
    except KeyError:
        raise ValueError(f"unsupported integration tier: {tier}") from None
    if event_name != "pull_request" or truncated:
        return True
    return any(
        _matches(path, pattern)
        for path in changed_paths
        for pattern in patterns
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tier", choices=sorted(TIER_PATTERNS), required=True)
    parser.add_argument("--event-name", default="pull_request")
    parser.add_argument("--truncated", action="store_true")
    parser.add_argument("--stdin", action="store_true")
    parser.add_argument("paths", nargs="*")
    args = parser.parse_args(argv)

    paths = list(args.paths)
    if args.stdin:
        paths.extend(line.rstrip("\r\n") for line in sys.stdin)

    selected = should_run(
        args.tier,
        paths,
        event_name=args.event_name,
        truncated=args.truncated,
    )
    print("true" if selected else "false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
