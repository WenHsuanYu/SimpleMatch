"""Contract tests for extracting a pinned vcpkg CLI from a verified OCI image."""

import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from vcpkg_tool_image import install_verified_tool, require_pinned_image


COMMIT = "9e593bb18ea69cc5095e012465dcd675a822ed0d"
IMAGE = "ghcr.io/example/simplematch-vcpkg-tool@sha256:" + "a" * 64
TOOL = b"verified vcpkg CLI for test only"
SHA512 = hashlib.sha512(TOOL).hexdigest()


class VcpkgToolImageTest(unittest.TestCase):
    def test_requires_immutable_digest_and_rejects_canonical_registry(self):
        self.assertEqual(require_pinned_image(IMAGE), IMAGE)
        for image in (
            "ghcr.io/example/simplematch-vcpkg-tool:latest",
            "ghcr.io/example/simplematch-vcpkg-tool@sha256:invalid",
            "localhost:5001/simplematch/vcpkg@sha256:" + "a" * 64,
        ):
            with self.subTest(image=image), self.assertRaises(ValueError):
                require_pinned_image(image)

    def test_verified_tool_installation_cleans_up_only_its_created_container(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = []

            def run(argv, **kwargs):
                commands.append(argv)
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-container-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).write_bytes(TOOL)
                return subprocess.CompletedProcess(argv, 0, "", "")

            install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual((root / "vcpkg").read_bytes(), TOOL)
            self.assertTrue((root / "vcpkg").stat().st_mode & 0o100)
            self.assertIn(["docker", "rm", "owned-container-123"], commands)
            self.assertTrue(any(args[:2] == ["docker", "cp"] for args in commands))

    def test_mismatch_fails_closed_without_touching_existing_binary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "vcpkg").write_bytes(b"existing WIP")

            def run(argv, **kwargs):
                self.assertEqual(argv[:2], ["git", "-C"])
                return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")

            with self.assertRaises(ValueError):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual((root / "vcpkg").read_bytes(), b"existing WIP")

    def test_existing_correct_binary_still_requires_matching_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "vcpkg").write_bytes(TOOL)

            def run(argv, **kwargs):
                return subprocess.CompletedProcess(argv, 0, "f" * 40 + "\n", "")

            with self.assertRaises(ValueError):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual((root / "vcpkg").read_bytes(), TOOL)

    def test_existing_correct_binary_without_execute_permission_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            existing = root / "vcpkg"
            existing.write_bytes(TOOL)
            existing.chmod(0o644)

            def run(argv, **kwargs):
                self.assertEqual(argv[:2], ["git", "-C"])
                return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")

            with self.assertRaisesRegex(ValueError, "not executable"):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual(existing.read_bytes(), TOOL)
            self.assertEqual(existing.stat().st_mode & 0o111, 0)

    def test_existing_executable_with_correct_checksum_is_reused_without_docker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            existing = root / "vcpkg"
            existing.write_bytes(TOOL)
            existing.chmod(0o755)

            def run(argv, **kwargs):
                self.assertEqual(argv[:2], ["git", "-C"])
                return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")

            install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual(existing.read_bytes(), TOOL)
            self.assertTrue(existing.stat().st_mode & 0o111)

    def test_concurrent_installation_never_replaces_another_writers_binary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = []

            def run(argv, **kwargs):
                commands.append(argv)
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).write_bytes(TOOL)
                    (root / "vcpkg").write_bytes(b"another writer")
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaises(FileExistsError):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertEqual((root / "vcpkg").read_bytes(), b"another writer")
            self.assertIn(["docker", "rm", "owned-123"], commands)

    def test_wrong_docker_copy_hash_rejects_installation_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = []

            def run(argv, **kwargs):
                commands.append(argv)
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).write_bytes(b"corrupt")
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaises(ValueError):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertFalse((root / "vcpkg").exists())
            self.assertIn(["docker", "rm", "owned-123"], commands)

    def test_cleanup_failure_does_not_mask_original_checksum_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = []

            def run(argv, **kwargs):
                commands.append(argv)
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).write_bytes(b"corrupt")
                if argv[:2] == ["docker", "rm"]:
                    raise subprocess.CalledProcessError(1, argv)
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaisesRegex(ValueError, "SHA-512 verification"):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertFalse((root / "vcpkg").exists())
            self.assertIn(["docker", "rm", "owned-123"], commands)

    def test_unlink_failure_does_not_mask_checksum_error_or_skip_container_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = []

            def run(argv, **kwargs):
                commands.append(argv)
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).write_bytes(b"corrupt")
                return subprocess.CompletedProcess(argv, 0, "", "")

            real_unlink = Path.unlink

            def reject_temporary_unlink(path, *args, **kwargs):
                if path.name.startswith(".vcpkg-cli-"):
                    raise PermissionError("synthetic temp cleanup failure")
                return real_unlink(path, *args, **kwargs)

            with patch.object(Path, "unlink", reject_temporary_unlink):
                with self.assertRaisesRegex(ValueError, "SHA-512 verification"):
                    install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertIn(["docker", "rm", "owned-123"], commands)
            self.assertFalse((root / "vcpkg").exists())

    def test_docker_copy_symlink_is_rejected_even_if_its_target_has_the_correct_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "other-executable"
            target.write_bytes(TOOL)

            def run(argv, **kwargs):
                if argv[:2] == ["git", "-C"]:
                    return subprocess.CompletedProcess(argv, 0, COMMIT + "\n", "")
                if argv[:2] == ["docker", "create"]:
                    return subprocess.CompletedProcess(argv, 0, "owned-123\n", "")
                if argv[:2] == ["docker", "cp"]:
                    Path(argv[-1]).unlink()
                    Path(argv[-1]).symlink_to(target)
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaisesRegex(ValueError, "regular file"):
                install_verified_tool(root, IMAGE, COMMIT, SHA512, run=run)
            self.assertFalse((root / "vcpkg").exists())
            self.assertEqual(target.read_bytes(), TOOL)


if __name__ == "__main__":
    unittest.main()
