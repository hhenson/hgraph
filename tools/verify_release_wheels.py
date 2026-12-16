"""Check the generated SDK in candidate and installed core release wheels."""

import argparse
import re
import subprocess
import sys
from importlib import metadata
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from tools.validate_release import parse_release_tag

HEADER = "include/hgraph/version.h"
PLATFORMS = {"manylinux_2_28_x86_64", "macosx_26_0_arm64", "win_amd64"}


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

    remaining = PLATFORMS.copy()
    for wheel in sorted(directory.glob("*.whl")):
        print(f"Checking {wheel.name}", flush=True)
        name, _, python, abi, platforms = wheel.stem.split("-")
        matches = remaining.intersection(platforms.split("."))
        if (name, python, abi) != ("hgraph", "cp312", "abi3") or len(matches) != 1:
            raise ValueError(f"unexpected or duplicate core wheel: {wheel.name}")
        platform = matches.pop()
        remaining.remove(platform)
        if candidate:
            # A push artifact still has sentinel package metadata. Only its
            # native stamp determines whether it is worth reusing.
            with ZipFile(wheel) as archive:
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
