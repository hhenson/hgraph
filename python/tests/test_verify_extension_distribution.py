"""Offline fixtures for the extension publishers' distribution-set checks."""

import io
import tarfile
from pathlib import Path
from zipfile import ZipFile

import pytest
import yaml

from tools.restamp_distribution import restamp_directory
from tools.verify_extension_distribution import verify_extension

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = "hgraph-kafka"
STEM = "hgraph_kafka"
TAG = "0.9.35"
PAIR = "manylinux_2_28_x86_64.manylinux2014_x86_64"
PLATFORMS = ("manylinux_2_28_x86_64", "macosx_26_0_arm64", "win_amd64")


def make_sdist(directory, version="0.0.0", *, name=PACKAGE, overrides=None):
    stem = name.replace("-", "_")
    root = f"{stem}-{version}"
    files = {
        "PKG-INFO": f"Name: {name}\nVersion: {version}\n",
        "pyproject.toml": f'[project]\nname = "{name}"\nversion = "{version}"\n',
    }
    files.update(overrides or {})
    with tarfile.open(directory / f"{root}.tar.gz", "w:gz") as archive:
        for member_name, content in files.items():
            if content is not None:
                data = content.encode()
                member = tarfile.TarInfo(f"{root}/{member_name}")
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))


def make_wheel(directory, platform, version="0.0.0", *, name=PACKAGE, filename_platform=None, tags=None):
    stem = name.replace("-", "_")
    info = f"{stem}-{version}.dist-info"
    wheel = directory / f"{stem}-{version}-cp312-abi3-{filename_platform or platform}.whl"
    with ZipFile(wheel, "w") as archive:
        archive.writestr(f"{info}/METADATA", f"Name: {name}\nVersion: {version}\n")
        archive.writestr(f"{info}/WHEEL", f"Wheel-Version: 1.0\n" + "".join(f"Tag: cp312-abi3-{t}\n" for t in (tags or filename_platform or platform).split(".")))
        archive.writestr(f"{info}/RECORD", f"{info}/RECORD,,\n")


def make_bundle(directory, version="0.0.0", *, name=PACKAGE):
    make_sdist(directory, version, name=name)
    for platform in PLATFORMS:
        make_wheel(directory, platform, version, name=name)


def test_complete_bundle_passes_before_and_after_restamping(tmp_path):
    make_bundle(tmp_path)
    verify_extension(tmp_path, PACKAGE, "0.0.0")

    restamp_directory(tmp_path, TAG)

    verify_extension(tmp_path, PACKAGE, TAG)
    with pytest.raises(ValueError, match="unexpected files"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_pep503_spelling_of_the_package_name_is_accepted(tmp_path):
    make_sdist(tmp_path, overrides={"PKG-INFO": "Name: hgraph_kafka\nVersion: 0.0.0\n"})
    for platform in PLATFORMS:
        make_wheel(tmp_path, platform)

    verify_extension(tmp_path, PACKAGE, "0.0.0")


@pytest.mark.parametrize("missing", ["sdist", *PLATFORMS])
def test_partial_download_is_rejected(tmp_path, missing):
    make_bundle(tmp_path)
    victim = (
        tmp_path / f"{STEM}-0.0.0.tar.gz"
        if missing == "sdist"
        else next(tmp_path.glob(f"*-{missing}.whl"))
    )
    victim.unlink()

    with pytest.raises(ValueError, match="missing"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_empty_download_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="missing"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


@pytest.mark.parametrize(
    "extra",
    ["notes.txt", "hgraph_web-0.0.0.tar.gz", "hgraph_kafka-0.0.1.tar.gz", "hgraph-0.0.0.tar.gz"],
)
def test_extra_or_stale_files_are_rejected(tmp_path, extra):
    make_bundle(tmp_path)
    (tmp_path / extra).write_bytes(b"stale")

    with pytest.raises(ValueError, match="unexpected files"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_stale_wheel_from_another_version_is_rejected(tmp_path):
    make_bundle(tmp_path)
    make_wheel(tmp_path, "win_amd64", TAG)

    with pytest.raises(ValueError, match="unexpected kafka|unexpected hgraph-kafka wheel"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_two_wheels_for_one_platform_are_rejected(tmp_path):
    make_bundle(tmp_path)
    make_wheel(
        tmp_path, "manylinux_2_28_x86_64", filename_platform=PAIR, tags=PAIR
    )

    with pytest.raises(ValueError, match="duplicate"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_foreign_package_wheel_is_rejected(tmp_path):
    make_bundle(tmp_path)
    next(tmp_path.glob("*-win_amd64.whl")).unlink()
    make_wheel(tmp_path, "win_amd64", name="hgraph-web")

    with pytest.raises(ValueError, match="unexpected hgraph-kafka wheel"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_wheel_metadata_must_name_the_package_and_version(tmp_path):
    make_bundle(tmp_path)
    wheel = next(tmp_path.glob("*-win_amd64.whl"))
    wheel.unlink()
    info = f"{STEM}-0.0.0.dist-info"
    with ZipFile(wheel, "w") as archive:
        archive.writestr(f"{info}/METADATA", f"Name: hgraph-web\nVersion: 0.0.0\n")
        archive.writestr(f"{info}/WHEEL", "Tag: cp312-abi3-win_amd64\n")

    with pytest.raises(ValueError, match="expected hgraph-kafka 0.0.0"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_wheel_tags_must_match_the_filename(tmp_path):
    make_bundle(tmp_path)
    next(tmp_path.glob("*-win_amd64.whl")).unlink()
    make_wheel(tmp_path, "macosx_26_0_arm64", filename_platform="win_amd64", tags="macosx_26_0_arm64")

    with pytest.raises(ValueError, match="WHEEL tags"):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


@pytest.mark.parametrize(
    "overrides, match",
    [
        ({"PKG-INFO": "Name: hgraph-web\nVersion: 0.0.0\n"}, "expected hgraph-kafka 0.0.0"),
        ({"PKG-INFO": "Name: hgraph-kafka\nVersion: 0.0.1\n"}, "expected hgraph-kafka 0.0.0"),
        ({"PKG-INFO": None}, "PKG-INFO"),
        (
            {"pyproject.toml": '[project]\nname = "hgraph-kafka"\nversion = "0.0.1"\n'},
            "pyproject.toml must declare",
        ),
    ],
)
def test_sdist_identity_is_checked(tmp_path, overrides, match):
    make_bundle(tmp_path)
    (tmp_path / f"{STEM}-0.0.0.tar.gz").unlink()
    make_sdist(tmp_path, overrides=overrides)

    with pytest.raises(ValueError, match=match):
        verify_extension(tmp_path, PACKAGE, "0.0.0")


def test_unnormalized_or_foreign_package_names_are_refused(tmp_path):
    with pytest.raises(ValueError, match="normalized hgraph extension"):
        verify_extension(tmp_path, "hgraph_kafka", "0.0.0")
    with pytest.raises(ValueError, match="normalized hgraph extension"):
        verify_extension(tmp_path, "requests", "0.0.0")


def test_restamp_refuses_inputs_that_collapse_to_one_tagged_wheel(tmp_path):
    # A synthetic 0.0.0 build and a 0.9.35 build of the same wheel restamp
    # to one filename; the second would silently replace the first.
    make_wheel(tmp_path, "win_amd64", "0.0.0")
    make_wheel(tmp_path, "win_amd64", TAG)
    before = sorted(p.name for p in tmp_path.iterdir())

    with pytest.raises(ValueError, match="would both restamp"):
        restamp_directory(tmp_path, TAG)

    assert sorted(p.name for p in tmp_path.iterdir()) == before


def test_restamp_refuses_inputs_that_collapse_to_one_tagged_sdist(tmp_path):
    make_sdist(tmp_path, "0.0.0")
    make_sdist(tmp_path, TAG)

    with pytest.raises(ValueError, match="would both restamp"):
        restamp_directory(tmp_path, TAG)


@pytest.mark.parametrize(
    "job, package",
    [
        ("publish-kafka", "hgraph-kafka"),
        ("publish-analytics", "hgraph-analytics"),
        ("publish-web", "hgraph-web"),
        ("publish-persistence", "hgraph-persistence"),
    ],
)
def test_publishers_verify_the_set_before_restamping_and_before_publishing(job, package):
    workflow = yaml.load(
        (ROOT / ".github/workflows/release-wheels.yml").read_text(), Loader=yaml.BaseLoader
    )
    steps = workflow["jobs"][job]["steps"]
    download = next(s for s in steps if s.get("uses", "").startswith("actions/download-artifact@"))
    restamp = next(s for s in steps if "restamp_distribution.py" in s.get("run", ""))
    publish = next(s for s in steps if s.get("uses", "").startswith("pypa/gh-action-pypi-publish@"))
    verify = [s for s in steps if "verify_extension_distribution" in s.get("run", "")]

    before, after = verify
    base = f"python -m tools.verify_extension_distribution dist {package} "
    assert before["run"] == base + '"$RELEASE_TAG" --candidate'
    assert after["run"] == base + '"$RELEASE_TAG"'
    assert steps.index(download) < steps.index(before) < steps.index(restamp)
    assert steps.index(restamp) < steps.index(after) < steps.index(publish)
    for step in verify:
        assert "if" not in step and "continue-on-error" not in step
        assert step["env"] == restamp["env"]
