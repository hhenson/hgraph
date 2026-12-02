from http.server import BaseHTTPRequestHandler, HTTPServer
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import tomllib
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import yaml

EXTENSION_ROOT = Path(__file__).resolve().parents[2]
REPOSITORY_ROOT = EXTENSION_ROOT.parents[1]
CORE_SDK_REQUIREMENT = "hgraph>=0.8.39"

AUDIT_SPEC = importlib.util.spec_from_file_location(
    "hgraph_kafka_audit_distribution",
    EXTENSION_ROOT / "tools" / "audit_distribution.py",
)
assert AUDIT_SPEC is not None and AUDIT_SPEC.loader is not None
AUDIT_MODULE = importlib.util.module_from_spec(AUDIT_SPEC)
AUDIT_SPEC.loader.exec_module(AUDIT_MODULE)

PATH_GATE_SPEC = importlib.util.spec_from_file_location(
    "hgraph_ci_path_gate",
    REPOSITORY_ROOT / "tools" / "ci_path_gate.py",
)
assert PATH_GATE_SPEC is not None and PATH_GATE_SPEC.loader is not None
PATH_GATE_MODULE = importlib.util.module_from_spec(PATH_GATE_SPEC)
PATH_GATE_SPEC.loader.exec_module(PATH_GATE_MODULE)


def _load(path: Path) -> dict:
    return tomllib.loads(path.read_text())


def test_kafka_is_a_separate_workspace_distribution():
    root = _load(REPOSITORY_ROOT / "pyproject.toml")
    project = _load(EXTENSION_ROOT / "pyproject.toml")

    assert root["tool"]["uv"]["workspace"]["members"] == ["extensions/*"]
    assert root["tool"]["uv"]["sources"]["hgraph"] == {"workspace": True}
    assert project["project"]["name"] == "hgraph-kafka"
    assert "uv" not in project.get("tool", {})
    assert project["tool"]["scikit-build"]["wheel"]["py-api"] == "cp312"
    assert project["tool"]["scikit-build"]["wheel"]["packages"] == [
        "python/hgraph_kafka"
    ]
    assert not any((EXTENSION_ROOT / "python" / "hgraph").rglob("*.py"))
    assert (
        REPOSITORY_ROOT / "python" / "hgraph" / "adaptors" / "kafka" / "__init__.py"
    ).is_file()
    assert CORE_SDK_REQUIREMENT in project["project"]["dependencies"]
    assert CORE_SDK_REQUIREMENT in project["build-system"]["requires"]
    assert "extensions/**" in root["tool"]["scikit-build"]["sdist"]["exclude"]


def test_native_extension_is_opt_in_and_standalone_buildable():
    root_cmake = (REPOSITORY_ROOT / "CMakeLists.txt").read_text()
    extension_cmake = (EXTENSION_ROOT / "CMakeLists.txt").read_text()

    assert (
        'option(HGRAPH_BUILD_KAFKA_EXTENSION "Build the first-party Kafka extension" OFF)'
        in root_cmake
    )
    assert "add_subdirectory(extensions/kafka)" in root_cmake
    assert "if(NOT TARGET hgraph::core)" in extension_cmake
    assert "find_package(hgraph CONFIG REQUIRED)" in extension_cmake
    assert "add_library(hgraph::kafka ALIAS hgraph_kafka)" in extension_cmake
    assert "target_compile_definitions(hgraph_kafka PRIVATE NOMINMAX)" in extension_cmake
    assert "install(EXPORT hgraphKafkaTargets" in extension_cmake


def test_windows_wheel_statically_links_non_system_dependencies():
    extension_cmake = (EXTENSION_ROOT / "CMakeLists.txt").read_text()

    assert "HGRAPH_KAFKA_BUILD_PYTHON AND (APPLE OR WIN32)" in extension_cmake
    assert "set(OPENSSL_USE_STATIC_LIBS TRUE)" in extension_cmake
    assert "MSVC AND OPENSSL_USE_STATIC_LIBS" in extension_cmake
    assert "/NODEFAULTLIB:libcrypto.lib" in extension_cmake
    assert "/NODEFAULTLIB:libssl.lib" in extension_cmake
    assert AUDIT_MODULE._unexpected_windows_dependencies(
        {
            "hgraph_stdlib.dll",
            "nanobind-abi3.dll",
            "python3.dll",
            "KERNEL32.dll",
            "VCRUNTIME140.dll",
            "api-ms-win-crt-runtime-l1-1-0.dll",
        }
    ) == []
    assert AUDIT_MODULE._unexpected_windows_dependencies(
        {"libssl-3-x64.dll", "libcrypto-3-x64.dll"}
    ) == ["libcrypto-3-x64.dll", "libssl-3-x64.dll"]
    assert AUDIT_MODULE._windows_dependencies_from_output(
        "  KERNEL32.dll\n    libssl-3-x64.dll\n"
    ) == {"KERNEL32.dll", "libssl-3-x64.dll"}
    assert AUDIT_MODULE._windows_dependencies_from_output(
        "    DLL Name: hgraph_stdlib.dll\n    DLL Name: libcrypto-3-x64.dll\n"
    ) == {"hgraph_stdlib.dll", "libcrypto-3-x64.dll"}


def test_kafka_uses_the_shared_release_version_contract():
    project_version = _load(EXTENSION_ROOT / "pyproject.toml")["project"]["version"]
    kafka_cmake = (EXTENSION_ROOT / "CMakeLists.txt").read_text()
    kafka_match = re.search(r"project\(hgraph_kafka VERSION ([^ ]+)", kafka_cmake)
    core_cmake = (REPOSITORY_ROOT / "CMakeLists.txt").read_text()
    core_match = re.search(
        r"project\(\s*hgraph\s+VERSION\s+(\d+\.\d+\.\d+)", core_cmake
    )

    assert project_version == "0.0.0"
    assert kafka_match is not None
    assert core_match is not None
    assert kafka_match.group(1) == core_match.group(1)


def test_ci_builds_and_tests_separate_kafka_artifacts():
    release_workflow = (
        REPOSITORY_ROOT / ".github/workflows/release-wheels.yml"
    ).read_text()
    wheel_workflows = "\n".join(
        (
            release_workflow,
            (
                REPOSITORY_ROOT / ".github/workflows/release-platform-wheel.yml"
            ).read_text(),
            (
                REPOSITORY_ROOT / ".github/workflows/test-platform-wheel.yml"
            ).read_text(),
            (REPOSITORY_ROOT / ".github/workflows/build-extension-wheel.yml").read_text(),
            (REPOSITORY_ROOT / "tools/build_extension_wheel.py").read_text(),
        )
    )
    native_workflow = (
        REPOSITORY_ROOT / ".github/workflows/native-cpp.yml"
    ).read_text()

    for artifact in (
        "kafka-distribution-sdist",
        "kafka-distribution-wheel-macos-26",
        "kafka-distribution-wheel-ubuntu-latest",
        "kafka-distribution-wheel-windows-latest",
    ):
        assert artifact in wheel_workflows
    test_workflow = (
        REPOSITORY_ROOT / ".github/workflows/test-platform-wheel.yml"
    ).read_text()
    assert "Run extension suites together" in test_workflow
    assert "extensions/kafka/python/tests" in test_workflow
    assert "-DHGRAPH_BUILD_KAFKA_EXTENSION=ON" in native_workflow
    assert "Build and test installed Kafka consumer" in native_workflow
    assert "run_kafka_broker_conformance.py" in native_workflow
    assert "hgraph_fabric_kafka_tests" in native_workflow
    assert '      - "*.*.*"' in release_workflow
    assert "hgraph-kafka-v_" not in release_workflow
    assert "pattern: kafka-distribution-*" in wheel_workflows
    assert release_workflow.count(
        'python tools/restamp_distribution.py dist "$RELEASE_TAG"'
    ) == 6
    assert "--wheel --no-isolation" in wheel_workflows
    assert "--sdist --no-isolation" in wheel_workflows
    assert "--skip-dependency-check" in wheel_workflows
    for dependency in (
        '"scikit-build-core==1.0.3"',
        '"nanobind==2.13.0"',
        '"ninja==1.13.0"',
        '"pyarrow==26.0.0"',
    ):
        assert dependency in wheel_workflows
    assert '"scikit-build-core>=0.11"' not in wheel_workflows
    assert '"pyarrow>=26,<27"' not in wheel_workflows


def test_kafka_integration_tier_is_path_gated_and_excluded_from_default_wheel_suites():
    for selected_path in (
        "extensions/kafka/src/librdkafka_service.cpp",
        "extensions/kafka/python/tests/test_runtime.py",
        "python/hgraph/adaptors/kafka/__init__.py",
        "include/hgraph/runtime/push_source_node.h",
        "src/hgraph/runtime/push_source_node.cpp",
        "include/hgraph/runtime/node_scheduler.h",
        "src/hgraph/runtime/executor.cpp",
        "include/hgraph/types/service_wiring.h",
        "src/hgraph/types/service_runtime.cpp",
        ".github/workflows/test-kafka-integration.yml",
    ):
        assert PATH_GATE_MODULE.should_run("kafka", [selected_path]), selected_path

    assert not PATH_GATE_MODULE.should_run(
        "kafka",
        [
            "extensions/web/src/client.cpp",
            "tests/cpp/test_graph_executor.cpp",
            "include/hgraph/lib/std/operators/math.h",
            "src/hgraph/lib/std/math.cpp",
            "docs/source/index.rst",
        ],
    )
    assert not PATH_GATE_MODULE.should_run(
        "kafka", ["extensions/kafka_other/README.md"]
    )
    assert PATH_GATE_MODULE.should_run(
        "kafka", ["extensions/web/src/client.cpp"], event_name="push"
    )
    assert PATH_GATE_MODULE.should_run(
        "kafka", ["extensions/web/src/client.cpp"], truncated=True
    )

    test_workflow = (
        REPOSITORY_ROOT / ".github/workflows/test-platform-wheel.yml"
    ).read_text()
    extension_builder = (
        REPOSITORY_ROOT / "tools/build_extension_wheel.py"
    ).read_text()
    release_workflow = (
        REPOSITORY_ROOT / ".github/workflows/release-wheels.yml"
    ).read_text()
    integration_workflow = (
        REPOSITORY_ROOT / ".github/workflows/test-kafka-integration.yml"
    ).read_text()

    assert '-m "not wip and not integration"' in test_workflow
    assert '"not wip and not integration"' in extension_builder
    assert "tools/ci_path_gate.py" in release_workflow
    assert "run-kafka-integration" in release_workflow
    for job in (
        "test-windows-kafka-integration",
        "test-macos-kafka-integration",
        "test-linux-kafka-integration",
    ):
        assert f"  {job}:\n" in release_workflow
    assert "uses: ./.github/workflows/test-kafka-integration.yml" in release_workflow
    assert "extensions/kafka/python/tests" in integration_workflow
    assert "--no-build --python 3.12" in integration_workflow
    assert "-q -m integration" in integration_workflow

    runtime_tests = (
        EXTENSION_ROOT / "python" / "tests" / "test_runtime.py"
    ).read_text()
    assert (
        '@pytest.mark.integration\n'
        '@pytest.mark.parametrize("clock", ["ARRIVAL", "RECORD_TIMESTAMP"])\n'
        '@pytest.mark.parametrize("assignment", ["INDEPENDENT", "GROUP"])\n'
        'def test_disconnect_preserves_initial_recovery_and_live_position('
    ) in runtime_tests


def test_fabric_kafka_broker_conformance_is_path_gated_in_native_ci():
    for selected_path in (
        "CMakeLists.txt",
        "extensions/fabric/src/kafka.cpp",
        "extensions/fabric/tests/test_kafka.cpp",
        "extensions/fabric/tools/run_kafka_broker_conformance.py",
        "extensions/kafka/src/librdkafka_service.cpp",
        "extensions/persistence/src/memory_store.cpp",
        "include/hgraph/lib/std/operators/collection.h",
        "include/hgraph/lib/std/operators/container.h",
        "include/hgraph/lib/std/operators/control.h",
        "include/hgraph/lib/std/operators/conversion.h",
        "include/hgraph/lib/std/operators/impl/container_impl.h",
        "include/hgraph/lib/std/operators/impl/conversion_impl.h",
        "include/hgraph/lib/std/operators/registration.h",
        "include/hgraph/lib/std/value_util.h",
        "include/hgraph/lib/testing/runtime_support.h",
        "include/hgraph/manifest/schema_descriptor.h",
        "include/hgraph/runtime/push_source_node.h",
        "src/hgraph/lib/std/operators/container_impl.cpp",
        "src/hgraph/lib/std/operators/conversion_impl_scalar.cpp",
        "src/hgraph/lib/std/operators/registration.cpp",
        "src/hgraph/runtime/executor.cpp",
        "include/hgraph/types/service_wiring.h",
        "src/hgraph/types/service_runtime.cpp",
        "include/hgraph/util/environment.h",
        "include/hgraph/util/scope.h",
        "include/hgraph/util/sha256.h",
        "src/hgraph/util/sha256.cpp",
        "tools/ci_path_gate.py",
        ".github/workflows/native-cpp.yml",
    ):
        assert PATH_GATE_MODULE.should_run("fabric-kafka", [selected_path]), (
            selected_path
        )

    assert not PATH_GATE_MODULE.should_run(
        "fabric-kafka",
        [
            "extensions/web/src/client.cpp",
            "extensions/analytics/src/module.cpp",
            "tests/cpp/test_graph_executor.cpp",
            "include/hgraph/lib/std/operators/math.h",
            "src/hgraph/lib/std/math.cpp",
            "docs/source/index.rst",
        ],
    )
    assert not PATH_GATE_MODULE.should_run(
        "fabric-kafka", ["extensions/fabric_other/README.md"]
    )
    assert PATH_GATE_MODULE.should_run("fabric-kafka", [])
    assert PATH_GATE_MODULE.should_run(
        "fabric-kafka", ["extensions/web/src/client.cpp"], event_name="push"
    )
    assert PATH_GATE_MODULE.should_run(
        "fabric-kafka", ["extensions/web/src/client.cpp"], truncated=True
    )

    native_workflow = (
        REPOSITORY_ROOT / ".github/workflows/native-cpp.yml"
    ).read_text()
    assert "pull-requests: read" in native_workflow
    assert "--tier fabric-kafka" in native_workflow
    assert '--github-event-stdin < "$GITHUB_EVENT_PATH"' in native_workflow
    assert "steps.fabric-kafka-gate.outputs.run == 'true'" in native_workflow
    assert "run_kafka_broker_conformance.py" in native_workflow


def _run_collector_and_gate_cli(
    *,
    event_payload: dict,
    live_pull: dict | None = None,
    live_pulls: list[dict] | None = None,
    file_pages: dict[int, list[dict]] | None = None,
    pull_status: int = 200,
    files_status: int = 200,
    truncate_files_by: int = 0,
    truncate_pull_by: int = 0,
    event_name: str = "pull_request",
) -> str:
    pages = file_pages or {}
    pull_responses = list(live_pulls) if live_pulls is not None else [live_pull]
    pull_index = 0

    class _StubGitHubHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            nonlocal pull_index
            parsed = urlsplit(self.path)
            if parsed.path.endswith("/files"):
                if files_status != 200:
                    self.send_response(files_status)
                    self.end_headers()
                    return
                page = int(parse_qs(parsed.query).get("page", ["1"])[0])
                body = json.dumps(pages.get(page, [])).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                if truncate_files_by > 0:
                    self.send_header(
                        "Content-Length", str(len(body) + truncate_files_by)
                    )
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                    self.close_connection = True
                    return
                self.end_headers()
                self.wfile.write(body)
                return

            if pull_status != 200:
                self.send_response(pull_status)
                self.end_headers()
                return
            current_pull = pull_responses[
                min(pull_index, len(pull_responses) - 1)
            ]
            pull_index += 1
            body = json.dumps(current_pull).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            if truncate_pull_by > 0:
                self.send_header(
                    "Content-Length", str(len(body) + truncate_pull_by)
                )
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                self.close_connection = True
                return
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), _StubGitHubHandler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    try:
        env = os.environ.copy()
        env.update(
            {
                "GITHUB_REPOSITORY": "hhenson/hgraph",
                "GITHUB_API_URL": f"http://127.0.0.1:{server.server_port}",
                "GITHUB_TOKEN": "test-token",
            }
        )
        completed = subprocess.run(
            [
                sys.executable,
                str(REPOSITORY_ROOT / "tools" / "ci_path_gate.py"),
                "--tier",
                "fabric-kafka",
                "--event-name",
                event_name,
                "--github-event-stdin",
            ],
            input=json.dumps(event_payload),
            check=True,
            capture_output=True,
            text=True,
            env=env,
        )
        return completed.stdout.strip()
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def test_pr_collector_and_gate_fail_safe_on_incomplete_file_lists():
    base_pr = {
        "number": 1960,
        "changed_files": 1,
        "head": {"sha": "a" * 40},
    }
    base_live = {"changed_files": 1, "head": {"sha": "a" * 40}}

    # Complete unrelated PR skips conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull=base_live,
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "false"
    )

    # Direct build and execution inputs trigger conformance through collector + gate.
    for path in (
        "CMakeLists.txt",
        "include/hgraph/lib/std/operators/conversion.h",
        "src/hgraph/lib/std/operators/conversion_impl_scalar.cpp",
        "include/hgraph/lib/testing/runtime_support.h",
        "include/hgraph/util/environment.h",
        "include/hgraph/util/scope.h",
        "extensions/fabric/tests/test_kafka.cpp",
    ):
        assert (
            _run_collector_and_gate_cli(
                event_payload={"pull_request": base_pr},
                live_pull=base_live,
                file_pages={1: [{"filename": path}]},
            )
            == "true"
        )

    # Short file list (2-file PR, 1-file docs response) fails safe to run conformance.
    two_file_pr = {**base_pr, "changed_files": 2}
    two_file_live = {**base_live, "changed_files": 2}
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": two_file_pr},
            live_pull=two_file_live,
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "true"
    )

    # Empty response fails safe even when changed_files is 0 or 2.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": two_file_pr},
            live_pull=two_file_live,
            file_pages={1: []},
        )
        == "true"
    )
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": {**base_pr, "changed_files": 0}},
            live_pull={**base_live, "changed_files": 0},
            file_pages={1: []},
        )
        == "true"
    )

    # Reviewed revision drift (newer PR push) fails safe to run conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull={"changed_files": 1, "head": {"sha": "b" * 40}},
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "true"
    )

    # Push during pagination (pre-check matches, file list replaced with 1 docs
    # file, post-check observes the new head) fails safe to run conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pulls=[
                {
                    "changed_files": 1,
                    "head": {"sha": "a" * 40},
                    "base": {"sha": "0" * 40},
                },
                {
                    "changed_files": 1,
                    "head": {"sha": "b" * 40},
                    "base": {"sha": "0" * 40},
                },
            ],
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "true"
    )

    # Base SHA drift during pagination fails safe even when head and count match.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pulls=[
                {
                    "changed_files": 1,
                    "head": {"sha": "a" * 40},
                    "base": {"sha": "0" * 40},
                },
                {
                    "changed_files": 1,
                    "head": {"sha": "a" * 40},
                    "base": {"sha": "1" * 40},
                },
            ],
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "true"
    )

    # Truncated HTTP bodies (http.client.IncompleteRead) exit 0 with true.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull=base_live,
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
            truncate_files_by=30,
        )
        == "true"
    )
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull=base_live,
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
            truncate_pull_by=30,
        )
        == "true"
    )

    # Count disagreement between event payload and live PR fails safe.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": two_file_pr},
            live_pull=base_live,
            file_pages={1: [{"filename": "docs/source/index.rst"}]},
        )
        == "true"
    )

    # Unavailable PR metadata or file list fails safe to run conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull=base_live,
            files_status=503,
        )
        == "true"
    )
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            pull_status=502,
        )
        == "true"
    )

    # Multi-page complete unrelated PR skips conformance; short second page runs it.
    page1 = [{"filename": f"docs/page1_{i}.rst"} for i in range(100)]
    page2 = [{"filename": f"docs/page2_{i}.rst"} for i in range(20)]
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": {**base_pr, "changed_files": 120}},
            live_pull={**base_live, "changed_files": 120},
            file_pages={1: page1, 2: page2},
        )
        == "false"
    )
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": {**base_pr, "changed_files": 120}},
            live_pull={**base_live, "changed_files": 120},
            file_pages={1: page1, 2: page2[:10]},
        )
        == "true"
    )

    # 3,000-file GitHub API cap fails safe to run conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": {**base_pr, "changed_files": 3000}},
            live_pull={**base_live, "changed_files": 3000},
            file_pages={1: page1},
        )
        == "true"
    )

    # Rename where previous_filename matches runs conformance.
    assert (
        _run_collector_and_gate_cli(
            event_payload={"pull_request": base_pr},
            live_pull=base_live,
            file_pages={
                1: [
                    {
                        "filename": "docs/moved.rst",
                        "previous_filename": "extensions/fabric/README.md",
                    }
                ]
            },
        )
        == "true"
    )

    # Non-PR events always run conformance without contacting the API.
    assert (
        _run_collector_and_gate_cli(
            event_payload={},
            pull_status=500,
            files_status=500,
            event_name="push",
        )
        == "true"
    )

    # Empty or malformed event JSON on stdin fails safe to run conformance.
    for raw_event in ("", "{not-json"):
        malformed = subprocess.run(
            [
                sys.executable,
                str(REPOSITORY_ROOT / "tools" / "ci_path_gate.py"),
                "--tier",
                "fabric-kafka",
                "--event-name",
                "pull_request",
                "--github-event-stdin",
            ],
            input=raw_event,
            check=True,
            capture_output=True,
            text=True,
        )
        assert malformed.stdout.strip() == "true"


def test_native_workflow_fabric_kafka_gate_handles_unreadable_event_file(
    tmp_path: Path,
):
    if sys.platform == "win32":
        pytest.skip("native-cpp fabric-kafka-gate step runs under Linux bash")
    bash = shutil.which("bash")
    assert bash is not None, "bash is required to execute the workflow step"

    workflow = yaml.safe_load(
        (REPOSITORY_ROOT / ".github/workflows/native-cpp.yml").read_text()
    )
    steps = workflow["jobs"]["native-cpp"]["steps"]
    gate_step = next(
        (step for step in steps if step.get("id") == "fabric-kafka-gate"),
        None,
    )
    assert gate_step is not None
    step_script = gate_step["run"]

    base_pr = {
        "number": 1960,
        "changed_files": 1,
        "head": {"sha": "a" * 40},
        "base": {"sha": "0" * 40},
    }

    class _UnrelatedPRHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            payload = (
                [{"filename": "docs/source/index.rst"}]
                if parsed.path.endswith("/files")
                else base_pr
            )
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    shim_bin = tmp_path / "bin"
    shim_bin.mkdir()
    (shim_bin / "python3").symlink_to(sys.executable)

    def run_step(event_path: Path) -> tuple[subprocess.CompletedProcess[str], str]:
        output_file = tmp_path / f"github-output-{event_path.name}.txt"
        output_file.write_text("", encoding="utf-8")
        env = os.environ.copy()
        env.update(
            {
                "PATH": f"{shim_bin}{os.pathsep}{env.get('PATH', '')}",
                "EVENT_NAME": "pull_request",
                "GITHUB_EVENT_PATH": str(event_path),
                "GITHUB_OUTPUT": str(output_file),
                "GITHUB_REPOSITORY": "hhenson/hgraph",
                "GITHUB_API_URL": f"http://127.0.0.1:{server.server_port}",
                "GITHUB_TOKEN": "test-token",
            }
        )
        completed = subprocess.run(
            [bash, "--noprofile", "--norc", "-eo", "pipefail", "-c", step_script],
            cwd=REPOSITORY_ROOT,
            env=env,
            capture_output=True,
            text=True,
        )
        return completed, output_file.read_text(encoding="utf-8")

    server = HTTPServer(("127.0.0.1", 0), _UnrelatedPRHandler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    try:
        readable = tmp_path / "readable-event.json"
        readable.write_text(
            json.dumps({"pull_request": base_pr}), encoding="utf-8"
        )
        ok_proc, ok_out = run_step(readable)
        assert ok_proc.returncode == 0, ok_proc.stderr
        assert "run=false\n" in ok_out

        missing_proc, missing_out = run_step(tmp_path / "missing-event.json")
        assert missing_proc.returncode == 0, missing_proc.stderr
        assert "run=true\n" in missing_out

        unreadable = tmp_path / "unreadable-event.json"
        unreadable.write_text(
            json.dumps({"pull_request": base_pr}), encoding="utf-8"
        )
        unreadable.chmod(0o000)
        try:
            assert unreadable.is_file()
            if os.geteuid() != 0:
                with pytest.raises(PermissionError):
                    unreadable.open("r", encoding="utf-8")
                proc, out = run_step(unreadable)
                assert proc.returncode == 0, proc.stderr
                assert "run=true\n" in out
        finally:
            unreadable.chmod(0o600)
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
