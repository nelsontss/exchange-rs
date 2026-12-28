import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import showcase_metrics as metrics


class MetricsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = patch.object(metrics, "ROOT", Path(directory.name))
        root.start()
        self.addCleanup(root.stop)
        self.rate = metrics.ROOT / "engine-pod/rate"
        self.rate.parent.mkdir()
        self.row = {"CPUPerc": "110.3%", "MemUsage": "1.25GiB / 2GiB",
                    "BlockIO": "1.049MB / 2MiB", "ID": "private"}

    @patch.object(metrics, "docker", return_value="")
    @patch.object(metrics.shutil, "disk_usage")
    def test_host_disk_respects_reserved_blocks(self, usage, _docker):
        usage.return_value = (16 << 30, 10 << 30, 5 << 30)
        result = metrics.collect("test", False)
        usage.assert_called_once_with("/")
        self.assertEqual(result["disk"], {"totalMiB": 16384, "usedMiB": 10240,
                                          "availableMiB": 5120, "usedPercent": 62.5})
        usage.side_effect = OSError()
        result = metrics.collect("test", False)
        self.assertNotIn("disk", result)
        self.assertIn("services", result)

    def test_numeric_fields_only(self):
        self.rate.write_text("0")
        sample = metrics.measure(self.row, "engine-pod", self.rate.stat().st_mtime)
        self.assertEqual(sample, {"cpu": 110.3, "memory": 1280, "read": 1,
                                  "written": 2, "ops": 0})

    def test_stale_malformed_or_linked_rate_omitted(self):
        for value in ["inf", "-10", "NaN", "bad"]:
            self.rate.write_text(value)
            self.assertNotIn("ops", metrics.measure(self.row, "engine-pod", self.rate.stat().st_mtime))
        self.rate.write_text("5")
        now = self.rate.stat().st_mtime
        self.assertNotIn("ops", metrics.measure(self.row, "engine-pod", now + 30))
        os.rename(self.rate, self.rate.with_suffix(".other"))
        self.rate.symlink_to(self.rate.with_suffix(".other"))
        self.assertNotIn("ops", metrics.measure(self.row, "engine-pod", now))

    @patch.object(metrics, "docker")
    def test_unrelated_containers_excluded(self, docker):
        docker.side_effect = ["other-db-1\ntest-kafka-1\nexchange-quick\n",
                              '{"Name":"test-kafka-1","CPUPerc":"1%","MemUsage":"1MB / 2GB"}']
        result = metrics.collect("test", False)
        self.assertEqual(list(result["services"]), ["kafka"])
        docker.assert_called_with("stats", "--no-stream", "--format", "{{json .}}", "test-kafka-1")


if __name__ == "__main__":
    unittest.main()
