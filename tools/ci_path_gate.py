#!/usr/bin/env python3
"""Path-based selection for integration test tiers."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable
import fnmatch
from http import client as http_client
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
from urllib import error as urllib_error
from urllib import parse as urllib_parse
from urllib import request as urllib_request

ROOT = Path(__file__).resolve().parents[1]
GITHUB_API_MAX_PR_FILES = 3000
GITHUB_API_PAGE_SIZE = 100
GITHUB_API_TIMEOUT_SECONDS = 15
_REPO_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

TIER_PATTERNS: dict[str, tuple[str, ...]] = {
    # The integration-marked cases of the core Python suite. A changed test file with such a
    # case selects the tier by itself (see _is_marked_core_test).
    "core": (
        "include/hgraph/lib/std/**",
        "include/hgraph/python/**",
        "include/hgraph/runtime/**",
        "include/hgraph/types/**",
        "python/*.cpp",
        "python/*.h",
        "python/hgraph/_wiring/**",
        "python/hgraph/adaptors/_async.py",
        "python/hgraph/adaptors/data_catalogue/**",
        "python/hgraph/adaptors/data_frame/**",
        "python/hgraph/adaptors/delta/**",
        "python/hgraph/adaptors/perspective/**",
        "python/hgraph/adaptors/sql/**",
        "python/hgraph/adaptors/tornado/**",
        "python/tests/adaptors/delta/**",
        "python/tests/adaptors/perspective/**",
        "python/tests/adaptors/sql/**",
        "python/tests/adaptors/tornado/**",
        "src/hgraph/lib/std/**",
        "src/hgraph/python/**",
        "src/hgraph/runtime/**",
        "src/hgraph/types/**",
        "pyproject.toml",
        "tools/ci_path_gate.py",
        ".github/workflows/release-wheels.yml",
        ".github/workflows/test-platform-wheel.yml",
    ),
    # The web extension's tests that serve on a real socket.
    "web": (
        "extensions/web/**",
        "include/hgraph/lib/std/operators/impl/json_impl.h",
        "include/hgraph/runtime/**",
        "include/hgraph/types/**",
        "python/hgraph/_wiring/**",
        "python/hgraph/adaptors/tornado/**",
        "src/hgraph/lib/std/operators/json_impl.cpp",
        "src/hgraph/runtime/**",
        "src/hgraph/types/**",
        "pyproject.toml",
        "tools/build_extension_wheel.py",
        "tools/ci_path_gate.py",
        ".github/workflows/build-extension-wheel.yml",
        ".github/workflows/release-wheels.yml",
        ".github/workflows/test-platform-wheel.yml",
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


def _is_marked_core_test(path: str) -> bool:
    """Whether a changed file of the core suite has a case marked integration.

    The wheel runs leave those cases out, so only this tier runs them.
    """
    if not _matches(path, "python/tests/**") or not path.endswith(".py"):
        return False
    try:
        return "mark.integration" in (ROOT / path).read_text(encoding="utf-8")
    except FileNotFoundError:  # The change removes the file.
        return False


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
    normalized_paths = [
        normalized
        for path in changed_paths
        if (normalized := _normalize(path))
    ]
    if not normalized_paths:
        return True
    if tier == "core" and any(map(_is_marked_core_test, normalized_paths)):
        return True
    return any(
        _matches(path, pattern)
        for path in normalized_paths
        for pattern in patterns
    )


def _is_non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _validated_api_base(api_url: str) -> str:
    parsed = urllib_parse.urlsplit(api_url.rstrip("/"))
    if parsed.scheme == "https" and parsed.netloc:
        return parsed.geturl()
    if (
        parsed.scheme == "http"
        and parsed.hostname in _LOOPBACK_HOSTS
        and parsed.netloc
    ):
        return parsed.geturl()
    raise ValueError(f"unsupported GitHub API URL: {api_url!r}")


def _fetch_github_json(url: str, token: str | None) -> Any:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "hgraph-ci-path-gate",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib_request.Request(url, headers=headers)
    with urllib_request.urlopen(req, timeout=GITHUB_API_TIMEOUT_SECONDS) as resp:
        if getattr(resp, "status", 200) != 200:
            raise ValueError(f"unexpected GitHub API status {resp.status}")
        return json.loads(resp.read().decode("utf-8"))


def collect_pull_request_files(
    event_payload: dict[str, Any],
    *,
    repository: str,
    api_url: str = "https://api.github.com",
    token: str | None = None,
    fetch_json: Callable[[str, str | None], Any] | None = None,
) -> tuple[list[str], bool]:
    """Collect changed PR paths and report whether the list is incomplete.

    Returns ``(paths, incomplete)``. Any unavailable API response, revision
    mismatch against the event's reviewed ``pull_request.head.sha``, empty
    file list, 3,000-file truncation cap, or disagreement with ``changed_files``
    marks the result ``incomplete=True`` so callers fail safe and run the tier.
    """
    fetcher = fetch_json or _fetch_github_json
    try:
        if not _REPO_PATTERN.match(repository):
            return [], True
        api_base = _validated_api_base(api_url)
        pull_request = event_payload.get("pull_request")
        if not isinstance(pull_request, dict):
            return [], True
        pull_number = pull_request.get("number")
        if not _is_non_negative_int(pull_number) or pull_number <= 0:
            return [], True
        head = pull_request.get("head")
        expected_head = head.get("sha") if isinstance(head, dict) else None
        if not isinstance(expected_head, str) or not expected_head:
            return [], True
        base = pull_request.get("base")
        expected_base = base.get("sha") if isinstance(base, dict) else None
        if expected_base is not None and (
            not isinstance(expected_base, str) or not expected_base
        ):
            return [], True

        event_count_raw = pull_request.get("changed_files")
        event_count = (
            event_count_raw if _is_non_negative_int(event_count_raw) else None
        )

        pull_url = f"{api_base}/repos/{repository}/pulls/{pull_number}"
        live_pull = fetcher(pull_url, token)
        if not isinstance(live_pull, dict):
            return [], True
        live_head_obj = live_pull.get("head")
        live_head = (
            live_head_obj.get("sha") if isinstance(live_head_obj, dict) else None
        )
        if live_head != expected_head:
            return [], True
        live_base_obj = live_pull.get("base")
        live_base = (
            live_base_obj.get("sha") if isinstance(live_base_obj, dict) else None
        )
        if expected_base is not None and live_base != expected_base:
            return [], True
        live_count = live_pull.get("changed_files")
        if not _is_non_negative_int(live_count):
            return [], True
        if event_count is not None and live_count != event_count:
            return [], True
        if live_count == 0 or live_count >= GITHUB_API_MAX_PR_FILES:
            return [], True

        files: list[Any] = []
        max_pages = (GITHUB_API_MAX_PR_FILES // GITHUB_API_PAGE_SIZE) + 1
        for page in range(1, max_pages + 1):
            files_url = (
                f"{api_base}/repos/{repository}/pulls/{pull_number}/files"
                f"?per_page={GITHUB_API_PAGE_SIZE}&page={page}"
            )
            page_items = fetcher(files_url, token)
            if not isinstance(page_items, list):
                return [], True
            files.extend(page_items)
            if len(files) >= GITHUB_API_MAX_PR_FILES:
                return [], True
            if len(page_items) < GITHUB_API_PAGE_SIZE:
                break

        if not files or len(files) != live_count:
            return [], True

        # Recheck PR revisions after pagination so a push or base update
        # between requests cannot replace the file list while keeping the count.
        post_pull = fetcher(pull_url, token)
        if not isinstance(post_pull, dict):
            return [], True
        post_head_obj = post_pull.get("head")
        post_head = (
            post_head_obj.get("sha") if isinstance(post_head_obj, dict) else None
        )
        post_base_obj = post_pull.get("base")
        post_base = (
            post_base_obj.get("sha") if isinstance(post_base_obj, dict) else None
        )
        post_count = post_pull.get("changed_files")
        if (
            post_head != expected_head
            or post_base != live_base
            or post_count != live_count
        ):
            return [], True

        paths: list[str] = []
        for entry in files:
            if not isinstance(entry, dict):
                return [], True
            filename = entry.get("filename")
            if not isinstance(filename, str) or not filename.strip():
                return [], True
            paths.append(filename)
            previous_filename = entry.get("previous_filename")
            if isinstance(previous_filename, str) and previous_filename.strip():
                paths.append(previous_filename)
        return paths, False
    except (
        OSError,
        http_client.HTTPException,
        urllib_error.URLError,
        ValueError,
        KeyError,
        TypeError,
    ) as exc:
        print(
            f"ci_path_gate: PR file list unavailable ({type(exc).__name__}); "
            "failing safe to run tier",
            file=sys.stderr,
        )
        return [], True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tier", choices=sorted(TIER_PATTERNS), required=True)
    parser.add_argument("--event-name", default="pull_request")
    parser.add_argument("--truncated", action="store_true")
    parser.add_argument("--stdin", action="store_true")
    parser.add_argument("--github-event-stdin", action="store_true")
    parser.add_argument("paths", nargs="*")
    args = parser.parse_args(argv)

    paths = list(args.paths)
    truncated = args.truncated
    if args.github_event_stdin:
        if args.event_name == "pull_request" and not truncated:
            try:
                raw_event = sys.stdin.read()
                if not raw_event.strip():
                    raise ValueError("empty GitHub event payload")
                event_payload = json.loads(raw_event)
                if not isinstance(event_payload, dict):
                    raise ValueError("GitHub event payload is not a JSON object")
                collected_paths, incomplete = collect_pull_request_files(
                    event_payload,
                    repository=os.environ.get("GITHUB_REPOSITORY", ""),
                    api_url=os.environ.get(
                        "GITHUB_API_URL", "https://api.github.com"
                    ),
                    token=os.environ.get("GITHUB_TOKEN"),
                )
                paths.extend(collected_paths)
                truncated = truncated or incomplete
            except (OSError, ValueError) as exc:
                print(
                    f"ci_path_gate: unable to read GitHub event ({type(exc).__name__}); "
                    "failing safe to run tier",
                    file=sys.stderr,
                )
                truncated = True
    elif args.stdin:
        paths.extend(line.rstrip("\r\n") for line in sys.stdin)

    selected = should_run(
        args.tier,
        paths,
        event_name=args.event_name,
        truncated=truncated,
    )
    print("true" if selected else "false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
