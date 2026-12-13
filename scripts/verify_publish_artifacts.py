#!/usr/bin/env python3
"""Check the registry release version and the exact distribution files to upload."""

import argparse
from email import policy
from email.parser import BytesParser
import json
from pathlib import Path
import re
import tomllib

from release_audit import ROOT, archive_members, privacy_findings, verify_tarball, verify_wheel

NPM_NAME = "dsh-plugin-azimuthd"
PYPI_NAME = "azimuthd"
PLUGIN = Path("packages") / NPM_NAME


def release_version(root: Path, tag: str) -> str:
    if re.fullmatch(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", tag) is None:
        raise ValueError(f"not a stable release tag: {tag}")
    version = tag[1:]
    project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    manifest = json.loads((root / PLUGIN / "package.json").read_bytes())
    if (project["name"], project["version"]) != (PYPI_NAME, version):
        raise ValueError(f"Python project name/version does not match {PYPI_NAME} {tag}")
    if (manifest["name"], manifest["version"]) != (NPM_NAME, version):
        raise ValueError(f"npm package name/version does not match {NPM_NAME} {tag}")
    repo = manifest["repository"]
    if (
        repo["url"].removeprefix("git+") != "https://github.com/iceglint/azimuthd.git"
        or repo["type"] != "git"
        or repo["directory"] != PLUGIN.as_posix()
    ):
        raise ValueError("npm repository metadata does not match the publishing repository")
    return version


def load_members(path: Path, kind: str) -> dict[str, bytes]:
    members, findings = archive_members(path, kind)
    if findings:
        raise ValueError(f"{path.name}: {findings}")
    for name, data in members.items():
        if privacy_findings(Path(name), data):
            raise ValueError(f"{path.name}: private metadata in {name}")
    return members


def check_python_metadata(data: bytes, version: str) -> None:
    metadata = BytesParser(policy=policy.default).parsebytes(data)
    if metadata.get_all("Name") != [PYPI_NAME] or metadata.get_all("Version") != [version]:
        raise ValueError("distribution metadata does not match the project and release tag")


def verify_python(root: Path, path: Path, version: str) -> None:
    prefix = f"{PYPI_NAME}-{version}"
    wheel = path / f"{prefix}-py3-none-any.whl"
    sdist = path / f"{prefix}.tar.gz"
    if set(path.iterdir()) != {wheel, sdist}:
        raise ValueError("expected exactly one release wheel and sdist")
    check_python_metadata(load_members(wheel, "wheel")[f"{prefix}.dist-info/METADATA"], version)
    check_python_metadata(load_members(sdist, "source_tar")[f"{prefix}/PKG-INFO"], version)
    if findings := verify_tarball(root, sdist, sdist=True):
        raise ValueError(f"sdist does not match public source: {findings}")
    if findings := verify_wheel(root, wheel):
        raise ValueError(f"wheel does not match public source: {findings}")


def verify_npm(root: Path, path: Path, version: str) -> None:
    tarball = path / f"{NPM_NAME}-{version}.tgz"
    if set(path.iterdir()) != {tarball}:
        raise ValueError("expected exactly one npm release tarball")
    load_members(tarball, "npm")
    if findings := verify_tarball(root, tarball, npm=True):
        raise ValueError(f"npm tarball does not match public source: {findings}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--pypi-dir", type=Path)
    parser.add_argument("--npm-dir", type=Path)
    args = parser.parse_args()
    try:
        version = release_version(ROOT, args.tag)
        if args.pypi_dir is not None:
            verify_python(ROOT, args.pypi_dir, version)
        if args.npm_dir is not None:
            verify_npm(ROOT, args.npm_dir, version)
    except (KeyError, OSError, ValueError) as exc:
        parser.exit(1, f"publish verification failed: {exc}\n")
    print(f"Release verification passed for {args.tag}")


if __name__ == "__main__":
    main()
