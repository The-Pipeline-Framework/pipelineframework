import copy
import hashlib
import importlib.util
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("central_bundle", ROOT / "system-tests/scripts/central-bundle.py")
bundle = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(bundle)
release = bundle.release
CONFIG = release.load(ROOT / "system-tests/components.yml")


def make_selection():
    components = {
        name: {"repository": value["repository"], "sha": "a" * 40, "mavenVersion": "26.12.4", "release": "reuse"}
        for name, value in CONFIG["components"].items()
        if value["kind"] == "maven"
    }
    harnesses = {
        name: {"repository": value["repository"], "sha": "c" * 40}
        for name, value in CONFIG["components"].items()
        if value["kind"] == "source"
    }
    selected = {
        "schemaVersion": 1,
        "productVersion": "26.12.5",
        "previousVersion": "26.12.4",
        "components": components,
        "testHarnesses": harnesses,
    }
    selected["components"]["contracts"].update(mavenVersion="26.12.5", sha="b" * 40, release="new")
    selected["components"]["compiler"].update(mavenVersion="26.12.5", sha="d" * 40, release="new")
    return selected


def populate_staged_artifact(repo_dir, artifact, sign=True, corrupt_sig=False):
    rel_dir = Path(*artifact["groupId"].split("."), artifact["artifactId"], artifact["version"])
    dest = Path(repo_dir) / rel_dir
    dest.mkdir(parents=True, exist_ok=True)
    for name in bundle.expected_base_files(artifact):
        payload = f"content-for-{artifact['artifactId']}-{name}".encode("utf-8")
        (dest / name).write_bytes(payload)
        if sign:
            sig = b"CORRUPT" if corrupt_sig else b"VALID-SIG:" + hashlib.sha256(payload).digest()
            (dest / f"{name}.asc").write_bytes(sig)


def fake_verify_sig(sig_path, file_path):
    expected = b"VALID-SIG:" + hashlib.sha256(file_path.read_bytes()).digest()
    if sig_path.read_bytes() != expected:
        raise ValueError(f"GPG signature verification failed for {file_path.name}")


class CentralBundleTest(unittest.TestCase):
    def test_reactor_parsing_respects_central_excludes_and_deploy_skip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pom.xml").write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<groupId>org.pipelineframework</groupId>"
                "<artifactId>sample-parent</artifactId>"
                "<version>26.12.5</version>"
                "<packaging>pom</packaging>"
                "<modules><module>pub</module><module>internal</module><module>excluded</module></modules>"
                "<profiles><profile><id>central-publishing</id><build><plugins>"
                "<plugin><artifactId>central-publishing-maven-plugin</artifactId>"
                "<configuration><excludeArtifacts><excludeArtifact>sample-excluded</excludeArtifact></excludeArtifacts></configuration>"
                "</plugin></plugins></build></profile></profiles></project>"
            )
            for mod, art, extra in [
                ("pub", "sample-pub", ""),
                ("internal", "sample-internal", "<properties><maven.deploy.skip>true</maven.deploy.skip></properties>"),
                ("excluded", "sample-excluded", ""),
            ]:
                (root / mod).mkdir()
                (root / mod / "pom.xml").write_text(
                    '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                    "<parent><groupId>org.pipelineframework</groupId><artifactId>sample-parent</artifactId><version>26.12.5</version></parent>"
                    f"<artifactId>{art}</artifactId>{extra}</project>"
                )
            parsed = bundle.parse_reactor_coordinates(root)
            self.assertTrue(parsed["hasCentralProfile"])
            self.assertEqual("26.12.5", parsed["version"])
            self.assertEqual(["sample-parent", "sample-pub"], [a["artifactId"] for a in parsed["publishable"]])
            self.assertEqual(["sample-excluded", "sample-internal"], parsed["excluded"])

    def test_reactor_parsing_follows_parent_not_aggregator_for_deploy_skip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pom.xml").write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<groupId>org.pipelineframework</groupId><artifactId>root-parent</artifactId><version>26.12.5</version>"
                "<packaging>pom</packaging><modules><module>agg</module></modules></project>"
            )
            (root / "agg/child").mkdir(parents=True)
            (root / "agg/pom.xml").write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<parent><groupId>org.pipelineframework</groupId><artifactId>root-parent</artifactId><version>26.12.5</version></parent>"
                "<artifactId>agg-only</artifactId><packaging>pom</packaging>"
                "<properties><maven.deploy.skip>true</maven.deploy.skip></properties>"
                "<modules><module>child</module></modules></project>"
            )
            (root / "agg/child/pom.xml").write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<parent><groupId>org.pipelineframework</groupId><artifactId>root-parent</artifactId><version>26.12.5</version><relativePath>../../pom.xml</relativePath></parent>"
                "<artifactId>real-plugin</artifactId></project>"
            )
            parsed = bundle.parse_reactor_coordinates(root)
            self.assertEqual(["root-parent", "real-plugin"], [a["artifactId"] for a in parsed["publishable"]])
            self.assertEqual(["agg-only"], parsed["excluded"])

    def test_component_pom_pins_validate_version_and_upstream_dependencies(self):
        selected = make_selection()
        with tempfile.TemporaryDirectory() as directory:
            pom = Path(directory) / "pom.xml"
            pom.write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<artifactId>pipelineframework-compiler</artifactId>"
                "<version>26.12.5</version>"
                "<properties><tpf.version>26.12.5</tpf.version></properties></project>"
            )
            bundle.verify_component_pom_pins(pom, "compiler", selected, CONFIG)
            pom.write_text(pom.read_text().replace("<tpf.version>26.12.5</tpf.version>", "<tpf.version>26.12.4</tpf.version>"))
            with self.assertRaisesRegex(ValueError, "does not match selected contracts version"):
                bundle.verify_component_pom_pins(pom, "compiler", selected, CONFIG)

    def test_allowed_coordinates_reject_undeclared_and_missing_artifacts(self):
        good = {
            "publishable": [{"groupId": "org.pipelineframework", "artifactId": "pipelineframework-compiler", "version": "26.12.5", "packaging": "jar"}],
            "excluded": [],
        }
        bundle.verify_allowed_coordinates("compiler", good, CONFIG)
        undeclared = copy.deepcopy(good)
        undeclared["publishable"].append({"groupId": "org.pipelineframework", "artifactId": "rogue-module", "version": "26.12.5", "packaging": "jar"})
        with self.assertRaisesRegex(ValueError, "undeclared publishable coordinate"):
            bundle.verify_allowed_coordinates("compiler", undeclared, CONFIG)
        missing = {"publishable": [], "excluded": []}
        with self.assertRaisesRegex(ValueError, "did not produce expected"):
            bundle.verify_allowed_coordinates("compiler", missing, CONFIG)

    def test_collect_verifies_signatures_checksums_missing_files_and_collisions(self):
        jar_art = {"groupId": "org.pipelineframework", "artifactId": "pipelineframework-compiler", "version": "26.12.5", "packaging": "jar"}
        pom_art = {"groupId": "org.pipelineframework", "artifactId": "pipelineframework-bom", "version": "26.12.5", "packaging": "pom"}
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory) / "m2"
            populate_staged_artifact(repo, jar_art, sign=True)
            populate_staged_artifact(repo, pom_art, sign=True)
            # Unexpected extra files in local m2 must never be collected into the bundle.
            extra_dir = repo / "org/pipelineframework/pipelineframework-compiler/26.12.5"
            (extra_dir / "pipelineframework-compiler-26.12.5-all.jar").write_bytes(b"huge-uber-jar")
            (extra_dir / "maven-metadata-local.xml").write_bytes(b"<metadata/>")

            entries = bundle.collect_artifact_entries([jar_art, pom_art], repo, require_signatures=True, verify_signature=fake_verify_sig)
            # 16 files for jar + 4 files for pom = 20 files total.
            self.assertEqual(20, len(entries))
            self.assertFalse(any("all.jar" in p or "maven-metadata" in p for p in entries))
            self.assertFalse(any(p.endswith(".asc.md5") or p.endswith(".asc.sha1") for p in entries))
            pom_key = "org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom"
            self.assertEqual(hashlib.md5(entries[pom_key]).hexdigest().encode("ascii"), entries[pom_key + ".md5"])
            self.assertEqual(hashlib.sha1(entries[pom_key]).hexdigest().encode("ascii"), entries[pom_key + ".sha1"])

            # Path collision is rejected.
            with self.assertRaisesRegex(ValueError, "collision"):
                bundle.collect_artifact_entries([pom_art, pom_art], repo, require_signatures=True, verify_signature=fake_verify_sig)

            # Corrupt signature is rejected.
            populate_staged_artifact(repo, pom_art, sign=True, corrupt_sig=True)
            with self.assertRaisesRegex(ValueError, "GPG signature verification failed"):
                bundle.collect_artifact_entries([pom_art], repo, require_signatures=True, verify_signature=fake_verify_sig)

            # Resources-only JAR without src/main/java does not require -javadoc.jar.
            res_only = {
                "groupId": "org.pipelineframework",
                "artifactId": "pipelineframework-aws-durable-coordination-deployment",
                "version": "26.12.5",
                "packaging": "jar",
                "hasJavaSources": False,
            }
            populate_staged_artifact(repo, res_only, sign=True)
            res_entries = bundle.collect_artifact_entries([res_only], repo, require_signatures=True, verify_signature=fake_verify_sig)
            self.assertEqual(12, len(res_entries))
            self.assertFalse(any(p.endswith("-javadoc.jar") for p in res_entries))

            # Missing artifact file is rejected.
            (extra_dir / "pipelineframework-compiler-26.12.5-javadoc.jar").unlink()
            with self.assertRaisesRegex(ValueError, "missing or empty staged release file"):
                bundle.collect_artifact_entries([jar_art], repo, require_signatures=True, verify_signature=fake_verify_sig)

    def test_bom_closure_accepts_staged_plus_central_and_rejects_gaps(self):
        selected = make_selection()
        bom_pom = ROOT / "framework/bom/pom.xml"
        all_coords = release.coordinates(selected, CONFIG, bom_pom)
        staged_paths = set()
        central_urls = set()
        for art in all_coords:
            rel_dir = Path(*art["groupId"].split("."), art["artifactId"], art["version"])
            if art["component"] in ("contracts", "compiler"):
                for name in release.artifact_files(art):
                    staged_paths.add((rel_dir / name).as_posix())
            else:
                for name in release.artifact_files(art):
                    central_urls.add(release.artifact_url(art, name))

        bundle.verify_bom_closure(selected, CONFIG, bom_pom, staged_paths, central_exists=lambda url: url in central_urls)

        # Removing one staged compiler JAR breaks closure.
        removed = next(p for p in staged_paths if "pipelineframework-compiler" in p and p.endswith(".jar"))
        with self.assertRaisesRegex(ValueError, "partial bundle staging"):
            bundle.verify_bom_closure(selected, CONFIG, bom_pom, staged_paths - {removed}, central_exists=lambda url: url in central_urls)

        # Removing a reused artifact from Central breaks closure.
        missing_url = next(iter(central_urls))
        with self.assertRaisesRegex(ValueError, "neither in combined bundle nor available on Central"):
            bundle.verify_bom_closure(selected, CONFIG, bom_pom, staged_paths, central_exists=lambda url: url in (central_urls - {missing_url}))

    def test_staged_resolution_attests_unpublished_new_and_central_reused(self):
        selected = make_selection()
        bom_artifacts = release.coordinates(selected, CONFIG, ROOT / "framework/bom/pom.xml")
        subset = [
            next(a for a in bom_artifacts if a["component"] == "compiler"),
            next(a for a in bom_artifacts if a["component"] == "runtime"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            staged_repo = Path(directory) / "staged"
            seed_repo = Path(directory) / "seed"
            populate_staged_artifact(staged_repo, subset[0], sign=False)
            downloaded = []

            def fake_download(url):
                downloaded.append(url)
                return f"central:{url}".encode("utf-8")

            attested = release.attest_artifacts(
                subset,
                download=fake_download,
                repository=seed_repo,
                staged_repository=staged_repo,
                staged_components={"compiler"},
            )
            self.assertEqual(2, len(attested["artifacts"]))
            # Only the reused runtime component was downloaded from Central.
            self.assertTrue(all("pipelineframework-compiler" not in u for u in downloaded))
            self.assertTrue(len(downloaded) >= 1)
            # Both components are materialized in seed_repo with matching SHA-256.
            for art in attested["artifacts"]:
                for file_info in art["files"]:
                    p = seed_repo.joinpath(*art["groupId"].split("."), art["artifactId"], art["version"], file_info["name"])
                    self.assertEqual(file_info["sha256"], hashlib.sha256(p.read_bytes()).hexdigest())

    def test_dry_run_upload_and_interrupted_run_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            entries = {
                "org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom": b"<project/>",
                "org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom.md5": b"d41d8cd98f00b204e9800998ecf8427e",
                "org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom.sha1": b"da39a3ee5e6b4b0d3255bfef95601890afd80709",
                "org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom.asc": b"-----BEGIN PGP SIGNATURE-----",
            }
            zip_path = work / "bundle.zip"
            meta = bundle.write_deterministic_zip(entries, zip_path)
            manifest = {"schemaVersion": 1, "productVersion": "26.12.5", "signed": True, **meta}

            # 1. Dry run never calls HTTP and produces a valid zip + record.
            calls = []
            def fail_if_called(*args, **kwargs):
                calls.append(args)
                raise AssertionError("dry run must not call HTTP")

            dry_record = bundle.upload_and_wait(zip_path, manifest, work / "dry.json", dry_run=True, http_call=fail_if_called)
            self.assertEqual("DRY_RUN_VALIDATED", dry_record["deploymentState"])
            self.assertEqual([], calls)
            with zipfile.ZipFile(zip_path) as z:
                self.assertEqual(sorted(entries), z.namelist())

            # 2. Unsigned bundle cannot be uploaded for real.
            unsigned = {**manifest, "signed": False}
            with self.assertRaisesRegex(ValueError, "unsigned bundle"):
                bundle.upload_and_wait(zip_path, unsigned, work / "bad.json", username="u", password="p", dry_run=False, http_call=fail_if_called)

            # 3. Normal upload sends 1 POST /upload and polls /status to PUBLISHED.
            states = iter(["PENDING", "VALIDATING", "PUBLISHED"])
            http_log = []
            def mock_http(url, method="POST", headers=None, data=None, timeout=300):
                http_log.append((method, url))
                if "/upload?" in url:
                    return 201, b"dep-uuid-123"
                if "/status?" in url:
                    return 200, json.dumps({"deploymentState": next(states), "purls": ["pkg:maven/org.pipelineframework/pipelineframework-bom@26.12.5"]}).encode()
                raise AssertionError(url)

            live_urls = set()
            def mock_exists(url):
                # Become visible after upload completes.
                return len(http_log) >= 4

            rec = bundle.upload_and_wait(
                zip_path,
                manifest,
                work / "live.json",
                username="user",
                password="secret",
                http_call=mock_http,
                exists=mock_exists,
                sleep=lambda _: None,
            )
            self.assertEqual("dep-uuid-123", rec["deploymentId"])
            self.assertEqual("PUBLISHED", rec["deploymentState"])
            self.assertEqual(1, sum(1 for _, u in http_log if "/upload?" in u))

            # 4. Resume by deployment ID never re-uploads.
            resume_log = []
            def mock_resume_http(url, method="POST", headers=None, data=None, timeout=300):
                resume_log.append(url)
                self.assertIn("/status?id=dep-uuid-123", url)
                return 200, json.dumps({"deploymentState": "PUBLISHED"}).encode()

            resumed = bundle.upload_and_wait(
                zip_path,
                manifest,
                work / "resumed.json",
                username="user",
                password="secret",
                resume_deployment_id="dep-uuid-123",
                http_call=mock_resume_http,
                exists=lambda _: True,
                sleep=lambda _: None,
            )
            self.assertEqual("resumed", resumed["mode"])
            self.assertEqual(1, len(resume_log))

            # 5. Partial Central state blocks duplicate upload (including JAR vs POM mismatch).
            manifest_two = copy.deepcopy(manifest)
            manifest_two["files"].append({
                "path": "org/pipelineframework/framework-parent/26.12.5/framework-parent-26.12.5.pom",
                "size": 10,
                "sha256": "0" * 64,
            })
            manifest_two["files"].append({
                "path": "org/pipelineframework/pipelineframework-compiler/26.12.5/pipelineframework-compiler-26.12.5.jar",
                "size": 10,
                "sha256": "1" * 64,
            })
            manifest_two["files"].append({
                "path": "org/pipelineframework/pipelineframework-compiler/26.12.5/pipelineframework-compiler-26.12.5-sources.jar",
                "size": 10,
                "sha256": "2" * 64,
            })
            vis = bundle._primary_visibility_paths(manifest_two)
            self.assertIn("org/pipelineframework/pipelineframework-compiler/26.12.5/pipelineframework-compiler-26.12.5.jar", vis)
            self.assertFalse(any(p.endswith("-sources.jar") for p in vis))
            with self.assertRaisesRegex(ValueError, "partial Central publication"):
                bundle.reconcile_before_upload(manifest_two, exists=lambda url: "pipelineframework-bom" in url)

            # 6. Dry run rejects corrupt or mismatched ZIP digest.
            bad_manifest = {**manifest, "bundleSha256": "0" * 64}
            with self.assertRaisesRegex(ValueError, "bundle SHA-256 does not match"):
                bundle.upload_and_wait(zip_path, bad_manifest, work / "corrupt.json", dry_run=True, http_call=fail_if_called)

            # 7. PUBLISHED deployment record is persisted before visibility verification can time out.
            timeout_record = work / "timeout.json"
            with self.assertRaisesRegex(TimeoutError, "not yet visible on repo1"):
                bundle.upload_and_wait(
                    zip_path,
                    manifest,
                    timeout_record,
                    username="user",
                    password="secret",
                    resume_deployment_id="dep-uuid-123",
                    http_call=mock_resume_http,
                    exists=lambda _: False,
                    poll_interval=0,
                    central_wait_max=0,
                    sleep=lambda _: None,
                )
            persisted = json.loads(timeout_record.read_text())
            self.assertEqual("dep-uuid-123", persisted["deploymentId"])
            self.assertEqual("PUBLISHED", persisted["deploymentState"])
            self.assertFalse(persisted["centralVisible"])

            # 8. Resume works without restaging bundle/bundle_manifest when visibility_paths are supplied.
            no_restage = bundle.upload_and_wait(
                None,
                None,
                work / "resumed-no-bundle.json",
                username="user",
                password="secret",
                resume_deployment_id="dep-uuid-123",
                http_call=mock_resume_http,
                exists=lambda _: True,
                sleep=lambda _: None,
                visibility_paths=["org/pipelineframework/pipelineframework-bom/26.12.5/pipelineframework-bom-26.12.5.pom"],
                product_version_override="26.12.5",
            )
            self.assertEqual("resumed", no_restage["mode"])
            self.assertEqual("PUBLISHED", no_restage["deploymentState"])
            self.assertTrue(no_restage["centralVisible"])

    def test_staged_parent_coordinates_includes_parents_and_skips_connectors_aggregator(self):
        selected = make_selection()
        selected["components"]["connectors"].update(mavenVersion="26.12.5", release="new")
        parents = release.staged_parent_coordinates(selected, CONFIG, {"contracts", "connectors"})
        artifact_ids = [p["artifactId"] for p in parents]
        self.assertIn("pipelineframework-contracts-parent", artifact_ids)
        self.assertIn("pipelineframework-connectors-parent", artifact_ids)
        self.assertIn("connector-maven-plugin", artifact_ids)
        self.assertIn("connector-mcp-maven-plugin", artifact_ids)
        self.assertIn("connector-openapi-maven-plugin", artifact_ids)
        self.assertNotIn("framework-connectors", artifact_ids)
        plugin_entry = next(p for p in parents if p["artifactId"] == "connector-maven-plugin")
        self.assertEqual("maven-plugin", plugin_entry["packaging"])


if __name__ == "__main__":
    unittest.main()
