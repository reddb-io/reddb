"""Exercise the release scanner without a Docker daemon or registry."""
import json
import unittest
from unittest.mock import patch

import check_images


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
            scan.side_effect = [unittest.mock.Mock(returncode=1), unittest.mock.Mock(returncode=0)]
            self.assertEqual(check_images.check(["ghcr.io/org/db@sha256:index"]), 1)
            self.assertEqual([c.args[0][-1] for c in scan.call_args_list],
                             ["ghcr.io/org/db@sha256:a", "ghcr.io/org/db@sha256:b"])
            self.assertIn("| linux/amd64 | 1.50 | 2.00 |", output.call_args_list[0].args[0])

    def test_no_platform_is_an_error(self):
        with patch.object(check_images, "docker", return_value='{"manifests": []}'):
            with self.assertRaises(ValueError):
                check_images.platforms("ghcr.io/org/db:latest")
