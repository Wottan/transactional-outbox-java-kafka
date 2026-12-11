"""Focused regression checks for the stage 1 image gate."""

import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "stage1_scan", Path(__file__).with_name("Scan-Stage1Images.py")
)
scanner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanner)


class Stage1ScanTest(unittest.TestCase):

    def setUp(self):
        self.identity = {"configDigest": "sha256:" + "a" * 64}
        self.report = {
            "Metadata": {"ImageID": self.identity["configDigest"]},
            "Results": [
                {"Class": "os-pkgs", "Type": "alpine", "Packages": [{"Name": "sqlite-libs"}],
                 "Vulnerabilities": [{"VulnerabilityID": "example-high", "Severity": "HIGH"},
                                     {"VulnerabilityID": "example-unknown", "Severity": "UNKNOWN"}]},
                {"Class": "lang-pkgs", "Type": "jar",
                 "Packages": [{"Name": "org.apache.kafka:kafka_2.13"}]},
            ],
        }
        self.warnings = "\n".join(
            f"2026-12-09T16:40:41Z\tWARN\t{message}"
            for message in scanner.INFORMATIONAL_WARNINGS
        )

    def assess(self, returncode=0, diagnostics=None):
        return scanner.assess_scan(
            self.report, self.identity, "kafka", returncode,
            self.warnings if diagnostics is None else diagnostics,
        )

    def test_informational_warnings_do_not_hide_high(self):
        result = self.assess()
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["blocking"][0]["VulnerabilityID"], "example-high")
        self.assertEqual(result["diagnostics"], self.warnings.splitlines())
        self.assertEqual(len(result["findingsBySeverity"]["UNKNOWN"]), 1)

    def test_informational_warnings_without_blocking_findings(self):
        self.report["Results"][0]["Vulnerabilities"].pop(0)
        self.assertEqual(self.assess()["status"], "scanned")

    def test_real_error_keeps_findings(self):
        result = self.assess(diagnostics=self.warnings + "\nnow\tERROR\tJava analysis failed")
        self.assertEqual(result["status"], "error")
        self.assertEqual(len(result["blocking"]), 1)
        self.assertEqual(self.assess(returncode=1)["status"], "error")

    def test_missing_java_inventory_still_fails(self):
        self.report["Results"].pop()
        with self.assertRaisesRegex(ValueError, "Missing Kafka"):
            self.assess()

    def test_mismatched_image_still_fails(self):
        self.report["Metadata"]["ImageID"] = "different"
        with self.assertRaisesRegex(ValueError, "different image"):
            self.assess()


if __name__ == "__main__":
    unittest.main()
