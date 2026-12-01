"""Install a checksum-verified vcpkg CLI from an immutable OCI image.

The image is an independently promoted, trusted tool artifact.  This command
does not invoke bootstrap-vcpkg.sh and never replaces an unknown local binary.
"""

import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path


PINNED_IMAGE = re.compile(r"ghcr\.io/[a-z0-9._/-]+@sha256:[a-f0-9]{64}\Z")
GIT_COMMIT = re.compile(r"[a-f0-9]{40}\Z")
SHA512 = re.compile(r"[a-f0-9]{128}\Z")


def require_pinned_image(image: str) -> str:
    """Reject tags, abbreviated digests, and the canonical local registry."""
    if PINNED_IMAGE.fullmatch(image) is None:
        raise ValueError("vcpkg tool image must use ghcr.io/<repository>@sha256:<64 hex>")
    return image


def file_sha512(path: Path) -> str:
    digest = hashlib.sha512()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def install_verified_tool(
    root: Path,
    image: str,
    commit: str,
    sha512: str,
    *,
    run=subprocess.run,
) -> None:
    """Copy only the CLI from a digest-pinned image after verifying the checkout.

    The temporary container is never started.  Only its exact returned ID is
    removed, even when copying or checksum validation fails.
    """
    require_pinned_image(image)
    if GIT_COMMIT.fullmatch(commit) is None or SHA512.fullmatch(sha512) is None:
        raise ValueError("vcpkg revision and SHA-512 must be full lowercase hexadecimal digests")
    destination = root / "vcpkg"
    actual = run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    ).stdout.strip()
    if actual != commit:
        raise ValueError("vcpkg checkout revision differs from required commit")
    if destination.exists() or destination.is_symlink():
        if destination.is_file() and not destination.is_symlink() and file_sha512(destination) == sha512:
            if destination.stat().st_mode & 0o111 == 0:
                raise ValueError("existing vcpkg executable has matching checksum but is not executable")
            return
        raise ValueError("existing vcpkg executable differs from pinned checksum; refusing overwrite")

    container_id = None
    temporary = None
    try:
        created = run(
            ["docker", "create", "--entrypoint", "/bin/true", image],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        container_id = created.stdout.strip()
        if not container_id or not re.fullmatch(r"[a-zA-Z0-9_-]+", container_id):
            raise ValueError("Docker did not return a container identity")
        with tempfile.NamedTemporaryFile(prefix=".vcpkg-cli-", dir=root, delete=False) as target:
            temporary = Path(target.name)
        run(
            ["docker", "cp", f"{container_id}:/opt/vcpkg/vcpkg", str(temporary)],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        if temporary.is_symlink() or not temporary.is_file():
            raise ValueError("extracted vcpkg CLI must be a regular file, not a symbolic link")
        if file_sha512(temporary) != sha512:
            raise ValueError("extracted vcpkg CLI failed pinned SHA-512 verification")
        temporary.chmod(0o755)
        # Atomic exclusive install: never overwrite a file created by another worker.
        os.link(temporary, destination)
    finally:
        original_failure = sys.exception()
        cleanup_failure = None
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError as failure:
                cleanup_failure = failure
        if container_id is not None:
            try:
                run(
                    ["docker", "rm", container_id],
                    capture_output=True,
                    text=True,
                    check=True,
                    timeout=30,
                )
            except (OSError, subprocess.SubprocessError) as failure:
                if cleanup_failure is None:
                    cleanup_failure = failure
                else:
                    cleanup_failure.add_note("Docker container cleanup also failed")
        if cleanup_failure is not None:
            if original_failure is not None:
                original_failure.add_note("Run-owned temporary resource cleanup also failed")
            else:
                raise cleanup_failure


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--sha512", required=True)
    args = parser.parse_args()
    install_verified_tool(args.root, args.image, args.commit, args.sha512)


if __name__ == "__main__":
    main()
