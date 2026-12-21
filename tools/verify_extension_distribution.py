"""Check one extension's downloaded or restamped distribution set.

An extension bundle is one source archive and one wheel per release platform,
nothing else. The publishers download a bundle by artifact pattern, so a
partial download, a stale artifact from another version or a foreign package
would otherwise be restamped and uploaded to PyPI unchecked.
"""

from __future__ import annotations

import argparse
import re
import tarfile
import tomllib
from email.message import Message
from email.parser import BytesHeaderParser
from pathlib import Path
from zipfile import ZipFile

from tools.restamp_distribution import _safe_archive_name
from tools.validate_release import parse_release_tag
from tools.verify_release_wheels import PLATFORMS, UNTAGGED_VERSION, classify_platform


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _require_identity(headers: Message, package: str, version: str, source: str) -> None:
    names = headers.get_all("Name", [])
    versions = headers.get_all("Version", [])
    if [normalize(n) for n in names] != [package] or versions != [version]:
        raise ValueError(
            f"{source}: expected {package} {version}, found Name {names!r} Version {versions!r}"
        )


def check_wheel(wheel: Path, package: str, version: str) -> str:
    stem = package.replace("-", "_")
    parts = wheel.stem.split("-")
    if len(parts) != 5 or parts[:4] != [stem, version, "cp312", "abi3"]:
        raise ValueError(f"unexpected {package} wheel: {wheel.name}")
    platform_list = parts[4]
    platform = classify_platform(set(platform_list.split(".")))
    if platform is None:
        raise ValueError(f"unexpected {package} wheel platforms: {wheel.name}")

    dist_info = f"{stem}-{version}.dist-info"
    with ZipFile(wheel) as archive:
        names = [_safe_archive_name(n) for n in archive.namelist()]
        metadata_files = [n for n in names if n.endswith(".dist-info/METADATA")]
        if metadata_files != [f"{dist_info}/METADATA"]:
            raise ValueError(f"{wheel.name}: expected one {dist_info}/METADATA")
        _require_identity(
            BytesHeaderParser().parsebytes(archive.read(metadata_files[0])),
            package,
            version,
            wheel.name,
        )
        wheel_info = BytesHeaderParser().parsebytes(archive.read(f"{dist_info}/WHEEL"))
        tags = wheel_info.get_all("Tag", [])
        expected = {f"cp312-abi3-{p}" for p in platform_list.split(".")}
        if set(tags) != expected:
            raise ValueError(f"{wheel.name}: WHEEL tags {tags!r} do not match the filename")
    return platform


def check_sdist(sdist: Path, package: str, version: str) -> None:
    root = f"{package.replace('-', '_')}-{version}"
    with tarfile.open(sdist, "r:gz") as archive:
        members = archive.getmembers()
        for filename in ("PKG-INFO", "pyproject.toml"):
            matches = [m for m in members if m.name == f"{root}/{filename}"]
            if len(matches) != 1 or not matches[0].isfile():
                raise ValueError(f"{sdist.name}: expected one regular {root}/{filename}")
            with archive.extractfile(matches[0]) as source:
                if filename == "PKG-INFO":
                    _require_identity(
                        BytesHeaderParser().parsebytes(source.read()), package, version, filename
                    )
                else:
                    project = tomllib.load(source).get("project", {})
                    if normalize(project.get("name", "")) != package or (
                        project.get("version") != version
                    ):
                        raise ValueError(
                            f"{sdist.name}: pyproject.toml must declare {package} {version}"
                        )


def verify_extension(directory: Path, package: str, version: str) -> None:
    """Require exactly the sdist and one wheel per platform, each naming package at version."""
    if normalize(package) != package or not package.startswith("hgraph-"):
        raise ValueError(f"expected a normalized hgraph extension name, got {package!r}")
    if not directory.is_dir():
        raise FileNotFoundError(f"{directory} is not a directory")

    stem = package.replace("-", "_")
    sdist = directory / f"{stem}-{version}.tar.gz"
    present = sorted(p.name for p in directory.iterdir())
    # Anything beyond the sdist and the wheels is a stale or foreign artifact.
    unexpected = [n for n in present if n != sdist.name and not n.endswith(".whl")]
    if unexpected:
        raise ValueError(f"unexpected files in the {package} distribution set: {unexpected}")
    if not sdist.is_file():
        raise ValueError(f"missing {package} source archive {sdist.name}; found {present}")
    check_sdist(sdist, package, version)

    remaining = set(PLATFORMS)
    for name in present:
        if not name.endswith(".whl"):
            continue
        platform = check_wheel(directory / name, package, version)
        if platform not in remaining:
            raise ValueError(f"duplicate {package} wheel for {platform}: {name}")
        remaining.remove(platform)
        print(f"Checked {name}", flush=True)
    if remaining:
        raise ValueError(f"missing {package} wheels for {sorted(remaining)}; found {present}")
    print(f"Verified {package} distribution set at {version}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("package")
    parser.add_argument("tag")
    parser.add_argument(
        "--candidate",
        action="store_true",
        help=f"expect the untagged {UNTAGGED_VERSION} sentinel version",
    )
    args = parser.parse_args()
    parse_release_tag(args.tag)
    verify_extension(args.directory, args.package, UNTAGGED_VERSION if args.candidate else args.tag)
