"""Capture the OCI descriptors and gate Trivy results for one CI image pair."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
from datetime import datetime, timezone


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def store(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def descriptor_chain(archive, image_id):
    """Find the unique runnable manifest for the recorded configuration."""
    with tarfile.open(archive) as image:
        def read(name):
            with image.extractfile(name) as blob:
                return blob.read()

        def blob(descriptor):
            identifier = descriptor["digest"]
            if not re.fullmatch(r"sha256:[a-f0-9]{64}", identifier):
                raise ValueError("Invalid descriptor digest")
            raw = read("blobs/" + identifier.replace(":", "/", 1))
            if digest(raw) != identifier or len(raw) != descriptor["size"]:
                raise ValueError("OCI descriptor integrity check failed")
            return json.loads(raw)

        def manifests(index, chain):
            for descriptor in index["manifests"]:
                node = blob(descriptor)
                current = [*chain, {"descriptor": descriptor, "content": node}]
                if "manifests" in node:
                    yield from manifests(node, current)
                elif node.get("config", {}).get("digest") == image_id:
                    config = blob(node["config"])
                    if (config["os"], config["architecture"]) == ("linux", "amd64"):
                        yield current, config

        raw = read("index.json")
        index = json.loads(raw)
        matches = list(manifests(index, []))
        if len({chain[-1]["descriptor"]["digest"] for chain, _ in matches}) != 1:
            raise ValueError("Expected one OCI manifest for recorded linux/amd64 configuration")
        chain, config = matches[0]
        docker_entries = json.loads(read("manifest.json"))
        if len(docker_entries) != 1 or digest(read(docker_entries[0]["Config"])) != image_id:
            raise ValueError("Docker archive and OCI configuration disagree")
        return {
            "archiveIndexDigest": digest(raw),
            "archiveIndex": raw.decode("utf-8"),
            "manifestChain": chain,
            "manifestDigest": chain[-1]["descriptor"]["digest"],
            "configDigest": image_id,
            "layerDiffIds": config["rootfs"]["diff_ids"],
            "platform": config["os"] + "/" + config["architecture"],
        }


def command(argv, evidence, name):
    result = subprocess.run(argv, capture_output=True, text=True, check=False)
    (evidence / f"{name}.log").write_text(result.stdout + result.stderr, encoding="utf-8")
    store(evidence / f"{name}-exit.json", {"exitCode": result.returncode})
    return result


def capture_databases(trivy, cache, evidence):
    failed = []
    for directory, flag in (("db", "--download-db-only"), ("java-db", "--download-java-db-only")):
        result = command([trivy, "image", "--cache-dir", str(cache), "--timeout", "12m", flag],
                         evidence, directory)
        if result.returncode:
            failed.append(directory)
            continue
        raw = (cache / directory / "metadata.json").read_bytes()
        (evidence / f"{directory}-metadata.json").write_bytes(raw)
        metadata = json.loads(raw)
        expires = datetime.fromisoformat(metadata["NextUpdate"].replace("Z", "+00:00"))
        if expires <= datetime.now(timezone.utc):
            failed.append(directory)
    if failed:
        raise ValueError("Unavailable or stale databases: " + ", ".join(failed))


def evaluate(report, identity, name):
    if report["Metadata"]["ImageID"] != identity["configDigest"]:
        raise ValueError("Trivy scanned a different image configuration")
    results = report["Results"]
    if not any(row.get("Type") == "alpine" and row.get("Class") == "os-pkgs" and row.get("Packages")
               for row in results):
        raise ValueError("Missing Alpine package inventory")
    if name == "kafka" and not any(
        row.get("Type") == "jar" and row.get("Class") == "lang-pkgs"
        and any(pkg.get("Name", "").rsplit(":", 1)[-1].startswith("kafka_")
                for pkg in row.get("Packages") or [])
        for row in results
    ):
        raise ValueError("Missing Kafka broker JAR package inventory")
    return [
        {key: finding.get(key) for key in ("VulnerabilityID", "PkgName", "InstalledVersion",
                                          "FixedVersion", "Severity")}
        for row in results for finding in row.get("Vulnerabilities") or []
    ]


def scan_image(trivy, cache, evidence, image, name):
    with tempfile.TemporaryDirectory() as scratch:
        archive = Path(scratch) / "image.tar"
        subprocess.run(["docker", "image", "save", "--platform", "linux/amd64",
                        "--output", str(archive), image["tag"]], check=True)
        identity = descriptor_chain(archive, image["id"])
        with archive.open("rb") as data:
            identity["archiveDigest"] = "sha256:" + hashlib.file_digest(data, "sha256").hexdigest()
        store(evidence / f"{name}-oci.json", identity)
        report_path = evidence / f"{name}-trivy.json"
        result = command([
            trivy, "image", "--cache-dir", str(cache), "--timeout", "12m",
            "--input", str(archive), "--skip-db-update", "--skip-java-db-update",
            "--scanners", "vuln", "--pkg-types", "os,library", "--list-all-pkgs",
            "--format", "json", "--output", str(report_path), "--no-progress",
        ], evidence, f"{name}-trivy")
        if result.returncode or re.search(r"\b(?:WARN|ERROR|FATAL)\b", result.stderr):
            raise ValueError("Trivy failed or reported diagnostics requiring review")
        findings = evaluate(json.loads(report_path.read_text(encoding="utf-8")), identity, name)
        blocking = [item for item in findings if item["Severity"] in {"HIGH", "CRITICAL"}]
        medium = [item for item in findings if item["Severity"] == "MEDIUM"]
        return {"status": "blocked" if blocking else "scanned", "blocking": blocking, "medium": medium,
                "ociManifestDigest": identity["manifestDigest"], "imageId": image["id"],
                "reportDigest": digest(report_path.read_bytes())}


def main():
    evidence = Path(os.environ["STAGE1_EVIDENCE"])
    record = json.loads((evidence / "run.json").read_text(encoding="utf-8-sig"))
    trivy = os.environ["STAGE1_TRIVY"]
    summary = {"commit": os.environ["GITHUB_SHA"], "runId": record["runId"], "images": {}}
    try:
        with tempfile.TemporaryDirectory() as cache:
            capture_databases(trivy, Path(cache), evidence)
            for name in ("postgres", "kafka"):
                try:
                    summary["images"][name] = scan_image(
                        trivy, Path(cache), evidence, record["images"][name], name
                    )
                except (OSError, ValueError, KeyError, subprocess.CalledProcessError,
                        tarfile.TarError) as exc:
                    summary["images"][name] = {"status": "error", "reason": str(exc)}
    finally:
        store(evidence / "trivy-summary.json", summary)
    for name, result in summary["images"].items():
        print(f"{name}: {result['status']}, {len(result.get('medium', []))} medium findings")
    if any(result["status"] != "scanned" for result in summary["images"].values()):
        raise SystemExit("Image security checks did not pass")


if __name__ == "__main__":
    main()
