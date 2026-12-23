"""Exercise the release scanner without a Docker daemon or registry."""
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

import check_images


def save_image(path, arch):
    """Write the metadata of a docker-format image archive."""
    files = {"manifest.json": [{"Config": "blobs/sha256/c", "Layers": []}],
             "blobs/sha256/c": {"os": "linux", "architecture": arch}}
    with tarfile.open(path, "w") as tar:
        for name, content in files.items():
            data = json.dumps(content).encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return path.resolve()


class PublishedImages(unittest.TestCase):
    def test_scan_immutable_linux_manifests_and_continue_after_findings(self):
        index = {"manifests": [
            {"platform": {"os": "unknown", "architecture": "unknown"}, "digest": "attestation"},
            {"platform": {"os": "linux", "architecture": "amd64"}, "digest": "sha256:a"},
            {"platform": {"os": "linux", "architecture": "arm64"}, "digest": "sha256:b"},
        ]}
        manifest = json.dumps({"layers": [{"size": 1048576}, {"size": 524288}]})
        with patch.object(check_images, "docker") as docker, patch("subprocess.run") as scan, \
                patch("builtins.print") as output, patch.dict("os.environ", {}, clear=True):
            docker.side_effect = [json.dumps(index)] + [manifest, "", "2097152"] * 2
            scan.side_effect = [Mock(returncode=1), Mock(returncode=0)]
            self.assertEqual(check_images.check(["ghcr.io/org/db@sha256:index"]), 1)
            # The complete command, so changes for local files cannot alter the release scan.
            self.assertEqual([c.args[0] for c in scan.call_args_list], [[
                "docker", "run", "--rm", "-v", "reddb-trivy-cache:/root/.cache/trivy", check_images.TRIVY,
                "image", "--timeout", "15m", "--image-src", "remote", "--platform", platform,
                "--cache-backend", "memory", "--no-progress", "--scanners", "vuln",
                "--severity", "HIGH,CRITICAL", "--exit-code", "1", ref,
            ] for platform, ref in [("linux/amd64", "ghcr.io/org/db@sha256:a"),
                                    ("linux/arm64", "ghcr.io/org/db@sha256:b")]])
            inspect = ("buildx", "imagetools", "inspect", "--raw")
            self.assertEqual([c.args for c in docker.call_args_list], [
                (*inspect, "ghcr.io/org/db@sha256:index"),
                *[call for platform, ref in [("linux/amd64", "ghcr.io/org/db@sha256:a"),
                                             ("linux/arm64", "ghcr.io/org/db@sha256:b")]
                  for call in [(*inspect, ref), ("pull", "--quiet", "--platform", platform, ref),
                               ("image", "inspect", "--format", "{{.Size}}", ref)]],
            ])
            self.assertIn("| linux/amd64 | 1.50 | 2.00 |", output.call_args_list[0].args[0])

    def scan_files(self, *targets, exits=()):
        with patch("subprocess.run", side_effect=[Mock(returncode=code) for code in exits]) as run, \
                patch.object(check_images, "docker", side_effect=AssertionError("registry access")), \
                patch("builtins.print"):
            return check_images.check(list(targets)), [call.args[0] for call in run.call_args_list]

    def test_local_files_use_the_release_rule_and_fail_when_trivy_does(self):
        with tempfile.TemporaryDirectory() as directory:
            amd64, arm64 = [save_image(Path(directory) / f"{arch}.tar", arch) for arch in ("amd64", "arm64")]
            targets = [f"linux/amd64={amd64}", f"linux/arm64={arm64}"]
            status, commands = self.scan_files(*targets, exits=[0, 0])
            self.assertEqual(status, 0)
            for command, path in zip(commands, [amd64, arm64], strict=True):
                self.assertIn(f"{path}:/image.tar:ro", command)
                self.assertEqual(command[command.index(check_images.TRIVY):], [
                    check_images.TRIVY, "image", "--timeout", "15m", "--input", "/image.tar",
                    "--cache-backend", "memory", "--no-progress", "--scanners", "vuln",
                    "--severity", "HIGH,CRITICAL", "--exit-code", "1"])
            # 1 is a finding or a scan error, 125 is Docker failing to start Trivy.
            for exits in ([1, 0], [0, 1], [125, 0]):
                status, commands = self.scan_files(*targets, exits=exits)
                self.assertEqual((status, len(commands)), (1, 2), exits)

    def test_local_file_must_be_a_readable_image_for_the_requested_platform(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            amd64 = save_image(root / "amd64.tar", "amd64")
            (root / "garbage.tar").write_bytes(b"not an image" * 100)
            with tarfile.open(root / "empty.tar", "w"):
                pass
            for target, error in [
                (f"linux/amd64={root / 'missing.tar'}", FileNotFoundError),
                (f"linux/amd64={root / 'garbage.tar'}", tarfile.ReadError),
                (f"linux/amd64={root / 'empty.tar'}", KeyError),
                (f"linux/arm64={amd64}", ValueError),
            ]:
                with self.subTest(target=target), self.assertRaises(error):
                    self.scan_files(target)
            with patch("tarfile.open", side_effect=PermissionError), self.assertRaises(PermissionError):
                self.scan_files(f"linux/amd64={amd64}")

    def test_no_platform_is_an_error(self):
        with patch.object(check_images, "docker", return_value='{"manifests": []}'):
            with self.assertRaises(ValueError):
                check_images.platforms("ghcr.io/org/db:latest")
