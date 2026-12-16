"""Offline fixtures for the tag workflow's core wheel checks."""

import io
import tarfile
from pathlib import Path
from zipfile import ZipFile

import pytest

from tools import verify_release_wheels as release
from tools.restamp_distribution import restamp_directory, restamp_wheel

TAG = "0.9.36rc1"
COMMIT = "d920dd2b313c6c44e782cc6f1a13cc845b8560c0"
TEMPLATE = Path(__file__).resolve().parents[2] / "include/hgraph/version.h.in"


def make_sdist(directory, version="0.0.0", *, overrides=None):
    root = f"hgraph-{version}"
    files = {
        "PKG-INFO": f"Name: hgraph\nVersion: {version}\n",
        "pyproject.toml": f'[project]\nname = "hgraph"\nversion = "{version}"\n',
    }
    files.update(overrides or {})
    with tarfile.open(directory / f"{root}.tar.gz", "w:gz") as archive:
        for name, content in files.items():
            if content is not None:
                data = content.encode()
                member = tarfile.TarInfo(f"{root}/{name}")
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))


def make_wheels(
    directory, version=TAG, commit=COMMIT, *, filenames=None, internal=None, metadata=None
):
    template = TEMPLATE.read_text().replace("@PROJECT_VERSION@", "0.8.0")
    for platform in ("manylinux_2_28_x86_64", "macosx_26_0_arm64", "win_amd64"):
        header = template.replace(
            "@HGRAPH_RELEASE_VERSION_STRING@", version if platform.startswith("manylinux") else TAG
        ).replace("@HGRAPH_GIT_COMMIT_HASH@", commit)
        if platform == "win_amd64":
            header = header.replace("\n", "\r\n")
        info = "hgraph-0.0.0.dist-info"
        platforms = (filenames or {}).get(platform, platform)
        wheel = directory / f"hgraph-0.0.0-cp312-abi3-{platforms}.whl"
        tags = (internal or {}).get(platform, platforms).split(".")
        with ZipFile(wheel, "w") as archive:
            archive.writestr("include/hgraph/version.h", header)
            archive.writestr(
                f"{info}/METADATA",
                metadata or "Metadata-Version: 2.1\nName: hgraph\nVersion: 0.0.0\n",
            )
            archive.writestr(
                f"{info}/WHEEL",
                "Wheel-Version: 1.0\nRoot-Is-Purelib: false\n"
                + "".join(f"Tag: cp312-abi3-{tag}\n" for tag in tags),
            )
            archive.writestr(
                f"{info}/RECORD",
                "".join(f"{name},,\n" for name in [*archive.namelist(), f"{info}/RECORD"]),
            )


@pytest.fixture
def installs(monkeypatch):
    targets = []

    def install(command, *, check):
        assert check and "--no-deps" in command and "--no-index" in command
        target = Path(command[command.index("--target") + 1])
        targets.append(target)
        assert command[command.index("--platform") + 1] in command[-1]
        with ZipFile(command[-1]) as archive:
            archive.extractall(target)

    monkeypatch.setattr(release.subprocess, "run", install)
    return targets


def prepare_download(directory):
    # Both fresh and reused downloads repeat the wheels-only check before restamping.
    release.verify_wheels(directory, TAG, COMMIT, candidate=True)
    restamp_directory(directory, TAG, expected_sdist="hgraph-0.0.0.tar.gz")


@pytest.mark.parametrize("reuse", [False, True])
def test_matching_wheels_pass_before_and_after_restamping(tmp_path, installs, reuse):
    make_wheels(tmp_path)
    if reuse:
        release.verify_wheels(tmp_path, TAG, COMMIT, candidate=True)
    make_sdist(tmp_path)
    prepare_download(tmp_path)
    assert not installs
    release.verify_wheels(tmp_path, TAG, COMMIT)
    assert len(set(installs)) == 3


@pytest.mark.parametrize("case", ["extra-windows", "old-windows", "duplicate-linux", "metadata"])
def test_invalid_input_wheels_block_reuse_and_restamping(tmp_path, case):
    linux = "manylinux_2_28_x86_64"
    make_wheels(
        tmp_path, metadata="Name: hgraph\nVersion: 0.9.35\n" if case == "metadata" else None
    )
    if case == "duplicate-linux":
        make_wheels(tmp_path, filenames={linux: f"{linux}.manylinux2014_x86_64"})
    elif case in ("extra-windows", "old-windows"):
        windows = next(tmp_path.glob("*win_amd64.whl"))
        original = windows.read_bytes()
        restamp_wheel(windows, "0.9.35")
        if case == "extra-windows":
            windows.write_bytes(original)
    with pytest.raises(ValueError, match="duplicate core wheel|expected .*0.0.0"):
        release.verify_wheels(tmp_path, TAG, COMMIT, candidate=True)
    make_sdist(tmp_path)
    downloaded = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(ValueError, match="duplicate core wheel|expected .*0.0.0"):
        prepare_download(tmp_path)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == downloaded


@pytest.mark.parametrize(
    "overrides",
    [
        {"PKG-INFO": None},
        {"pyproject.toml": None},
        {
            "PKG-INFO": "Name: other\nVersion: {version}\n",
            "pyproject.toml": '[project]\nname = "other"\nversion = "{version}"\n',
        },
        {"PKG-INFO": "Name: other\nVersion: {version}\n"},
        {"pyproject.toml": '[project]\nname = "other"\nversion = "{version}"\n'},
        {"PKG-INFO": "Name: hgraph\nVersion: 0.9.35\n"},
        {"pyproject.toml": '[project]\nname = "hgraph"\nversion = "0.9.35"\n'},
        {"PKG-INFO": "Name: hgraph\nVersion: {version}\nVersion: 0.9.35\n"},
        {"pyproject.toml": '[project]\nname = "hgraph"\n'},
        {"PKG-INFO": "Version: {version}\n"},
    ],
)
@pytest.mark.parametrize("version", ["0.0.0", TAG])
def test_source_identity_before_restamp_and_upload(tmp_path, installs, overrides, version):
    make_wheels(tmp_path)
    if version == TAG:
        restamp_directory(tmp_path, TAG)
    make_sdist(
        tmp_path,
        version,
        overrides={name: text and text.format(version=version) for name, text in overrides.items()},
    )
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(ValueError, match="PKG-INFO|pyproject.toml"):
        if version == TAG:
            release.verify_wheels(tmp_path, TAG, COMMIT)
        else:
            prepare_download(tmp_path)
    assert not installs
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize("versions", [(), ("0.9.35",), ("0.0.0", "0.9.35")])
def test_invalid_download_is_rejected_before_any_restamping(tmp_path, versions):
    make_wheels(tmp_path)
    release.verify_wheels(tmp_path, TAG, COMMIT, candidate=True)
    for version in versions:
        make_sdist(tmp_path, version)
    downloaded = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(ValueError, match="expected exactly hgraph-0.0.0.tar.gz"):
        prepare_download(tmp_path)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == downloaded


@pytest.mark.parametrize("versions", [(), ("0.9.35",), (TAG, "0.9.35")])
def test_upload_requires_exactly_the_tagged_core_sdist(tmp_path, installs, versions):
    make_wheels(tmp_path)
    restamp_directory(tmp_path, TAG)
    for version in versions:
        make_sdist(tmp_path, version)
    with pytest.raises(ValueError, match="expected exactly hgraph-0.9.36rc1.tar.gz"):
        release.verify_wheels(tmp_path, TAG, COMMIT)


@pytest.mark.parametrize("candidate", [True, False])
@pytest.mark.parametrize(
    ("filenames", "internal"),
    [
        ({"win_amd64": "macosx_26_0_arm64.win_amd64"}, {}),
        ({}, {"win_amd64": "manylinux_2_28_x86_64"}),
        ({"manylinux_2_28_x86_64": "manylinux_2_28_x86_64.manylinux_2_28_aarch64"}, {}),
        (
            {"manylinux_2_28_x86_64": "manylinux_2_28_x86_64.manylinux2014_x86_64"},
            {"manylinux_2_28_x86_64": "manylinux_2_28_x86_64"},
        ),
    ],
)
def test_conflicting_platforms_block_reuse_and_publication(
    tmp_path, installs, candidate, filenames, internal
):
    make_wheels(tmp_path, filenames=filenames, internal=internal)
    if not candidate:
        make_sdist(tmp_path)
        restamp_directory(tmp_path, TAG)
    with pytest.raises(ValueError, match="platform|WHEEL"):
        release.verify_wheels(tmp_path, TAG, COMMIT, candidate=candidate)


def test_compatible_manylinux_tags_count_as_one_platform(tmp_path, installs):
    linux = "manylinux_2_28_x86_64"
    make_wheels(tmp_path, filenames={linux: f"manylinux2014_x86_64.{linux}.manylinux_2_17_x86_64"})
    release.verify_wheels(tmp_path, TAG, COMMIT, candidate=True)
    make_sdist(tmp_path)
    restamp_directory(tmp_path, TAG)
    release.verify_wheels(tmp_path, TAG, COMMIT)
    assert len(installs) == 3


@pytest.mark.parametrize("candidate", [True, False])
@pytest.mark.parametrize(
    ("version", "commit", "field"),
    [
        ("0.8.0-dev", COMMIT, "release_version_string"),
        ("0.9.36", COMMIT, "release_version_string"),
        (TAG, COMMIT[:-1] + "1", "git_commit_hash"),
        (TAG, COMMIT[:12], "git_commit_hash"),
        (TAG, "unknown", "git_commit_hash"),
    ],
)
def test_wrong_stamp_rejects_reuse_and_blocks_publication(
    tmp_path, installs, candidate, version, commit, field
):
    make_wheels(tmp_path, version, commit)
    if not candidate:
        make_sdist(tmp_path)
        restamp_directory(tmp_path, TAG)
    with pytest.raises(ValueError, match=field):
        release.verify_wheels(tmp_path, TAG, COMMIT, candidate=candidate)


def test_installed_metadata_must_also_match_the_tag(tmp_path):
    make_wheels(tmp_path)
    with ZipFile(next(tmp_path.glob("*.whl"))) as archive:
        archive.extractall(tmp_path)
    with pytest.raises(ValueError, match="found hgraph 0.0.0"):
        release.verify_installed(tmp_path, TAG, COMMIT)


def test_missing_platform_cannot_pass_by_checking_other_wheels(tmp_path):
    make_wheels(tmp_path)
    next(tmp_path.glob("*win_amd64.whl")).unlink()
    with pytest.raises(ValueError, match="missing core wheels.*win_amd64"):
        release.verify_wheels(tmp_path, TAG, COMMIT, candidate=True)


def test_abbreviated_expected_commit_is_never_accepted(tmp_path):
    make_wheels(tmp_path, commit=COMMIT[:12])
    with pytest.raises(ValueError, match="full tagged commit"):
        release.verify_wheels(tmp_path, TAG, COMMIT[:12], candidate=True)


@pytest.mark.parametrize("field", ["git_commit_hash", "release_version_string"])
def test_missing_or_duplicate_stamp_is_rejected(field):
    header = (
        TEMPLATE.read_text()
        .replace("@HGRAPH_RELEASE_VERSION_STRING@", TAG)
        .replace("@HGRAPH_GIT_COMMIT_HASH@", COMMIT)
    )
    declaration = next(line for line in header.splitlines() if field in line)
    for replacement in ("", declaration + "\n" + declaration):
        with pytest.raises(ValueError, match=field):
            release.verify_stamp(header.replace(declaration, replacement), TAG, COMMIT)
