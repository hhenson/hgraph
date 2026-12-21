"""Check candidate wheel SDKs and the complete restamped core distribution set."""

import argparse
import re
import subprocess
import sys
from email.parser import BytesHeaderParser
from importlib import metadata
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from tools.restamp_distribution import require_metadata, require_sdist
from tools.validate_release import parse_release_tag

HEADER = "include/hgraph/version.h"
UNTAGGED_VERSION = "0.0.0"
LINUX = "manylinux_2_28_x86_64"
PLATFORMS = {LINUX, "macosx_26_0_arm64", "win_amd64"}


def classify_platform(platforms: set[str]) -> str | None:
    """Return the release platform a wheel's tag set stands for, or None."""
    # auditwheel can advertise several compatible glibc baselines for x86_64.
    if LINUX in platforms and all(
        re.fullmatch(r"manylinux(?:1|2010|2014|_[0-9]+_[0-9]+)_x86_64", p) for p in platforms
    ):
        return LINUX
    if len(platforms) == 1 and platforms <= PLATFORMS:
        return next(iter(platforms))
    return None


def wheel_platform(wheel: Path, archive: ZipFile, expected_version: str) -> str:
    name, version, python, abi, platform_list = wheel.stem.split("-")
    if (name, python, abi) != ("hgraph", "cp312", "abi3"):
        raise ValueError(f"unexpected core wheel: {wheel.name}")
    if version != expected_version:
        raise ValueError(f"expected hgraph {expected_version}, found {name} {version}")

    platforms = set(platform_list.split("."))
    platform = classify_platform(platforms)
    if platform is None:
        raise ValueError(f"unexpected core wheel platforms: {wheel.name}")

    dist_info = f"{name}-{version}.dist-info"
    metadata_files = [p for p in archive.namelist() if p.endswith(".dist-info/METADATA")]
    if metadata_files != [f"{dist_info}/METADATA"]:
        raise ValueError(f"{wheel.name}: expected one {dist_info}/METADATA")
    require_metadata(archive.read(metadata_files[0]), name, version, wheel.name)
    info = archive.read(f"{dist_info}/WHEEL")
    tags = BytesHeaderParser().parsebytes(info).get_all("Tag", [])
    if set(tags) != {f"{python}-{abi}-{p}" for p in platforms}:
        raise ValueError(f"WHEEL tags {tags!r} do not match {wheel.name}")
    return platform


def verify_stamp(header: str, tag: str, commit: str) -> None:
    for field, expected in (("release_version_string", tag), ("git_commit_hash", commit)):
        values = re.findall(
            rf'^inline constexpr std::string_view {field} = "([^"]*)";\r?$',
            header,
            re.MULTILINE,
        )
        if values != [expected]:
            raise ValueError(f"expected {field} = {expected!r}, found {values!r}")


def verify_installed(target: Path, tag: str, commit: str) -> None:
    # Limit discovery to this installation even if the runner has hgraph installed.
    (distribution,) = metadata.distributions(path=[str(target)])
    if distribution.name != "hgraph" or distribution.version != tag:
        raise ValueError(f"expected hgraph {tag}, found {distribution.name} {distribution.version}")
    header = distribution.locate_file(HEADER)
    verify_stamp(header.read_text(encoding="utf-8"), tag, commit)


def verify_wheels(directory: Path, tag: str, commit: str, *, candidate: bool = False) -> None:
    parse_release_tag(tag)
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"expected full tagged commit, got {commit!r}")

    # Only the final download includes the sdist. Check its tagged name before upload.
    if not candidate:
        require_sdist(sorted(directory.glob("*.tar.gz")), directory / f"hgraph-{tag}.tar.gz")

    remaining = PLATFORMS.copy()
    for wheel in sorted(directory.glob("*.whl")):
        print(f"Checking {wheel.name}", flush=True)
        with ZipFile(wheel) as archive:
            platform = wheel_platform(wheel, archive, UNTAGGED_VERSION if candidate else tag)
            if platform not in remaining:
                raise ValueError(f"duplicate core wheel: {wheel.name}")
            remaining.remove(platform)
            if candidate:
                # Push artifacts still have sentinel package versions.
                verify_stamp(archive.read(HEADER).decode(), tag, commit)
                continue

        # Install each foreign platform into its own prefix without importing
        # the binaries. Platform-native execution is covered by the test jobs.
        with TemporaryDirectory() as target:
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "install",
                    "--no-index",
                    "--no-deps",
                    "--no-compile",
                    "--platform",
                    platform,
                    "--target",
                    target,
                    str(wheel),
                ],
                check=True,
            )
            verify_installed(Path(target), tag, commit)

    if remaining:
        raise ValueError(f"missing core wheels for {sorted(remaining)}")
    print(f"Verified core SDK release {tag} at {commit}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("tag")
    parser.add_argument("commit")
    parser.add_argument("--candidate", action="store_true")
    args = parser.parse_args()
    verify_wheels(args.directory, args.tag, args.commit, candidate=args.candidate)
