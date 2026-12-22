"""Release builds expose independent work without weakening artifact gates."""

import importlib.util
import re
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "extension_wheel_builder", ROOT / "tools/build_extension_wheel.py"
)
BUILDER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BUILDER)


def workflow(name):
    return yaml.load((ROOT / ".github/workflows" / name).read_text(),
                     Loader=yaml.BaseLoader)


def needs(job):
    values = job.get("needs", [])
    return {values} if isinstance(values, str) else set(values)


def test_core_tests_and_extensions_start_after_only_the_matching_core():
    jobs = workflow("release-wheels.yml")["jobs"]
    # The combined tests read the integration gate from validate-release, which
    # only a direct dependency exposes. reuse-build already waits for that job,
    # so naming it does not delay them.
    assert needs(jobs["reuse-build"]) == {"validate-release"}
    for platform in ("windows", "macos", "linux"):
        core = f"build-{platform}-wheel"
        early = jobs[f"test-{platform}-core-wheel"]
        extensions = jobs[f"build-{platform}-extensions"]
        assert needs(early) == {"reuse-build", core}
        assert early["with"]["suite"] == "core"
        assert needs(extensions) == {"reuse-build", core}
        assert needs(jobs[f"test-{platform}-wheel"]) == {
            "validate-release", "reuse-build", core, f"build-{platform}-extensions",
        }


def test_tag_builds_and_reuse_use_the_validated_tag_and_peeled_commit():
    jobs = workflow("release-wheels.yml")["jobs"]
    tag = next(step for step in jobs["validate-release"]["steps"] if step.get("id") == "tag")
    assert 'git rev-parse "refs/tags/${RELEASE_TAG}^{commit}"' in tag["run"]
    assert 'test "$commit" = "$(git rev-parse HEAD)"' in tag["run"]

    stamp = "-DHGRAPH_RELEASE_VERSION=${{ needs.validate-release.outputs.release-version }}"
    for platform in ("windows", "macos", "linux"):
        build = jobs[f"build-{platform}-wheel"]
        assert "needs.reuse-build.outputs.run-id == ''" in build["if"]
        if platform == "linux":
            step = next(s for s in build["steps"] if s.get("name") == "Build stable ABI wheel")
            assert stamp in step["env"]["CMAKE_ARGS"]
        else:
            assert stamp in build["with"]["cmake_args"]

    reuse = jobs["reuse-build"]
    assert reuse["outputs"]["run-id"] == "${{ steps.check.outputs.run-id }}"
    check = next(step for step in reuse["steps"] if step.get("id") == "check")
    assert check["env"]["RUN_ID"] == "${{ steps.find.outputs.run-id }}"
    assert (
        'if python3 -m tools.verify_release_wheels candidate "$RELEASE_TAG" "$RELEASE_COMMIT" --candidate; then'
        in check["run"]
    )
    assert 'echo "run-id=$RUN_ID" >> "$GITHUB_OUTPUT"' in check["run"].split("else")[0]


def test_failed_candidate_download_leaves_reuse_unset_for_all_fresh_builds():
    jobs = workflow("release-wheels.yml")["jobs"]
    reuse = jobs["reuse-build"]
    steps = reuse["steps"]
    download = next(s for s in steps if s.get("uses", "").startswith("actions/download-artifact@"))
    assert download["with"]["run-id"] == "${{ steps.find.outputs.run-id }}"
    assert download["continue-on-error"] == "true"
    # A failed download has outcome=failure even though its conclusion is success.
    # Skip the only step that exports an ID, even if partial files were written.
    check = next(step for step in steps if step.get("id") == "check")
    assert steps.index(download) < steps.index(check)
    assert check["if"] == f"steps.{download['id']}.outcome == 'success'"
    assert reuse["outputs"]["run-id"] == "${{ steps.check.outputs.run-id }}"
    for job in ("build-sdist", "build-linux-wheel", "build-macos-wheel", "build-windows-wheel"):
        assert needs(jobs[job]) == {"validate-release", "reuse-build"}
        assert jobs[job]["if"] == "needs.reuse-build.outputs.run-id == ''"


def test_all_publishers_wait_for_installed_wheels_on_both_release_paths():
    jobs = workflow("release-wheels.yml")["jobs"]
    verify = jobs["verify-core"]
    assert "needs.reuse-build.outputs.run-id != '' ||" in verify["if"]
    steps = verify["steps"]
    download = next(s for s in steps if s.get("uses", "").startswith("actions/download-artifact@"))
    assert "continue-on-error" not in download and "if" not in download
    assert download["with"]["run-id"] == "${{ needs.reuse-build.outputs.run-id || github.run_id }}"
    restamp = next(s for s in steps if "restamp_distribution.py" in s.get("run", ""))
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    assert restamp["run"].splitlines() == [
        'python -m tools.verify_release_wheels dist "$RELEASE_TAG" "$RELEASE_COMMIT" --candidate || exit 1',
        f'python tools/restamp_distribution.py dist "$RELEASE_TAG" --expected-sdist hgraph-{version}.tar.gz',
    ]
    assert "if" not in restamp and "continue-on-error" not in restamp
    check = next(
        s for s in steps if s is not restamp and "tools.verify_release_wheels" in s.get("run", "")
    )
    assert (
        check["run"]
        == 'python -m tools.verify_release_wheels dist "$RELEASE_TAG" "$RELEASE_COMMIT"'
    )
    assert (
        restamp["env"]
        == check["env"]
        == {
            "RELEASE_TAG": "${{ needs.validate-release.outputs.release-version }}",
            "RELEASE_COMMIT": "${{ needs.validate-release.outputs.release-commit }}",
        }
    )
    upload = next(s for s in steps if s.get("uses", "").startswith("actions/upload-artifact@"))
    assert steps.index(download) < steps.index(restamp) < steps.index(check) < steps.index(upload)
    assert "if" not in upload and "continue-on-error" not in check
    assert upload["with"]["name"] == "verified-core"
    assert upload["with"]["path"].splitlines() == ["dist/*.whl", "dist/*.tar.gz"]
    assert jobs["publish"]["steps"][0]["with"] == {"name": "verified-core", "path": "dist"}

    for job in jobs.values():
        if any(
            step.get("uses", "").startswith("pypa/gh-action-pypi-publish@")
            for step in job.get("steps", [])
        ):
            assert "verify-core" in needs(job)
            before_reuse = job["if"].split("needs.reuse-build.outputs.run-id")[0]
            assert "needs.verify-core.result == 'success' &&" in before_reuse


def test_extension_wheels_build_independently():
    jobs = workflow("release-extension-wheels.yml")["jobs"]
    assert set(jobs) == set(BUILDER.PACKAGES)
    for package, job in jobs.items():
        assert job["with"]["package"] == package
        assert job["uses"] == "./.github/workflows/build-extension-wheel.yml"
        assert needs(job) == set()


def test_each_extension_is_tested_before_its_artifact_is_uploaded():
    for job in workflow("build-extension-wheel.yml")["jobs"].values():
        steps = job["steps"]
        build = next(i for i, step in enumerate(steps)
                     if step.get("name") == "Build, audit, and test selected extension")
        upload = next(i for i, step in enumerate(steps)
                      if step.get("uses", "").startswith("actions/upload-artifact@"))
        assert build < upload
        assert "if" not in steps[upload]  # Failed tests must not publish a wheel.


def test_host_upload_retries_failures_without_weakening_the_artifact_gate():
    steps = workflow("build-extension-wheel.yml")["jobs"]["host"]["steps"]
    uploads = [step for step in steps
               if step.get("uses", "").startswith("actions/upload-artifact@")]
    assert len(uploads) == 3
    first, second, last = uploads
    assert first["id"] == "upload_first"
    assert first["continue-on-error"] == "true"
    assert second["id"] == "upload_second"
    assert second["if"] == "steps.upload_first.outcome == 'failure'"
    assert second["continue-on-error"] == "true"
    assert last["if"] == "steps.upload_second.outcome == 'failure'"
    assert "continue-on-error" not in last
    assert "overwrite" not in first["with"]
    assert second["with"] == last["with"] == {**first["with"], "overwrite": "true"}
    assert last["with"]["if-no-files-found"] == "error"
    for previous, attempt, delay in ((first, second, "sleep 10"),
                                     (second, last, "sleep 30")):
        wait = steps[steps.index(attempt) - 1]
        assert wait["if"] == f"steps.{previous['id']}.outcome == 'failure'"
        assert wait["run"] == delay


def test_extension_read_permissions_are_granted_to_each_job():
    builder = workflow("build-extension-wheel.yml")
    assert builder["permissions"] == {}
    for job in builder["jobs"].values():
        assert job["permissions"] == {"actions": "read", "contents": "read"}


def test_native_macos_selects_openssl_3_before_configuring_curl():
    steps = workflow("native-cpp.yml")["jobs"]["native-cpp"]["steps"]
    select = next(i for i, step in enumerate(steps)
                  if step.get("name") == "Select OpenSSL 3 on macOS")
    configure = next(i for i, step in enumerate(steps)
                     if step.get("name") == "Configure native C++ tests")
    assert select < configure
    step = steps[select]
    assert step["if"] == "runner.os == 'macOS'"
    assert "brew list --versions openssl@3 >/dev/null || brew install openssl@3" in step["run"]
    assert 'openssl_root="$(brew --prefix openssl@3)"' in step["run"]
    assert 'OPENSSL_ROOT_DIR=$openssl_root' in step["run"]
    assert 'cp -R "$openssl_root/include/openssl"' in step["run"]
    assert 'CPATH=$RUNNER_TEMP/hgraph-openssl-include${CPATH:+:$CPATH}' in step["run"]
    assert '>> "$GITHUB_ENV"' in step["run"]


def test_core_and_extensions_use_one_immutable_manylinux_image():
    core = workflow("release-wheels.yml")["jobs"]["build-linux-wheel"]["container"]["image"]
    extension = workflow("build-extension-wheel.yml")["jobs"]["linux"]["container"]["image"]
    assert core == extension
    assert re.fullmatch(r"quay\.io/pypa/manylinux_2_28_x86_64:[\d.-]+@sha256:[a-f0-9]{64}", core)


@pytest.mark.parametrize("package", BUILDER.PACKAGES)
def test_repair_keeps_arrow_and_sdk_libraries_with_their_owners(package):
    excluded = BUILDER.manylinux_excludes(package, 26)
    assert {"libarrow.so.2600", "libarrow_compute.so.2600",
            "libarrow_acero.so.2600", "libhgraph_runtime.so",
            "libhgraph_wiring.so", "libhgraph_stdlib.so",
            "libnanobind-abi3.so"} <= set(excluded)
    assert ("libarrow_s3.so.2600" in excluded) == (package == "persistence")
    assert ("libparquet.so.2600" in excluded) == (package == "persistence")
    assert "libhgraph_persistence.so" not in excluded


def test_unrepaired_linux_wheel_is_not_accepted():
    with pytest.raises(AssertionError):
        BUILDER.verify_wheel(
            Path("hgraph_kafka-0.0.0-cp312-abi3-linux_x86_64.whl"), "kafka", True
        )


def test_extension_build_rejects_a_core_wheel_without_its_sdk(monkeypatch, tmp_path):
    monkeypatch.setattr(BUILDER.metadata, "distribution",
                        lambda name: SimpleNamespace(locate_file=lambda path: tmp_path))
    with pytest.raises(FileNotFoundError, match="matching core wheel"):
        BUILDER.build_extension("kafka", manylinux=True)


@pytest.mark.parametrize("package", ["--help", "../web", "kafka -Cbad=value", "web/../../"])
def test_untrusted_package_selection_never_reaches_a_build_command(monkeypatch, package):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid selection reached SDK discovery or a command")

    monkeypatch.setattr(BUILDER.metadata, "distribution", unexpected)
    monkeypatch.setattr(BUILDER.subprocess, "check_call", unexpected)
    with pytest.raises(ValueError, match="unsupported extension package"):
        BUILDER.build_extension(package, manylinux=True)


@pytest.mark.parametrize("library_dir", ["lib", "lib64"])
def test_extension_tests_use_the_repaired_artifact_and_matching_sdk(
        monkeypatch, tmp_path, library_dir):
    sdk = tmp_path / "sdk"
    config = sdk / library_dir / "cmake/hgraph/hgraphConfig.cmake"
    config.parent.mkdir(parents=True)
    config.touch()
    monkeypatch.setattr(BUILDER, "ROOT", tmp_path)
    monkeypatch.setattr(BUILDER.metadata, "distribution",
                        lambda name: SimpleNamespace(locate_file=lambda path: sdk))
    calls = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        if command[1:3] == ["-m", "build"]:
            output = Path(command[command.index("--outdir") + 1])
            output.mkdir()
            (output / "hgraph_kafka-0.0.0-cp312-abi3-linux_x86_64.whl").touch()
        elif command[0] == "auditwheel":
            output = Path(command[command.index("--wheel-dir") + 1])
            (output / "hgraph_kafka-0.0.0-cp312-abi3-manylinux_2_28_x86_64.whl").touch()

    monkeypatch.setattr(BUILDER.subprocess, "check_call", run)
    BUILDER.build_extension("kafka", manylinux=True)
    assert "-Cbuild-dir=.ci-build/kafka/{wheel_tag}" in calls[0][0]
    assert calls[0][1]["env"]["CMAKE_PREFIX_PATH"].startswith(str(sdk))
    commands = [command for command, _ in calls]
    install = next(command for command in commands if command[1:4] == ["-m", "pip", "install"])
    assert "--no-deps" in install
    assert "--force-reinstall" in install
    assert Path(install[-1]).parent == tmp_path / "kafka-dist"
    assert "manylinux_2_28_x86_64" in install[-1]
    assert commands[-1][1:3] == ["-m", "pytest"]
    assert str(tmp_path / "extensions/kafka/python/tests") in commands[-1]
