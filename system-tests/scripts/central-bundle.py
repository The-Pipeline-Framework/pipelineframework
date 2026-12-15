#!/usr/bin/env python3
"""Build, validate, and publish one combined Maven Central bundle for a TPF product release."""
import argparse
import base64
import hashlib
import importlib.util
import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime, timezone
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("product_release", Path(__file__).with_name("product-release.py"))
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)

ROOT = release.ROOT
NS = release.NS
require = release.require
CENTRAL_PORTAL_API = "https://central.sonatype.com/api/v1/publisher"
ZIP_FIXED_DATE_TIME = (2026, 1, 1, 0, 0, 0)
TERMINAL_FAILURE_STATES = {"FAILED", "DROPPED"}


def _text(element, path, default=""):
    found = element.find(path, NS)
    if found is None or found.text is None:
        return default
    return found.text.strip()


def _has_central_publishing_profile(pom_root):
    return any(_text(p, "m:id") == "central-publishing" for p in pom_root.findall("m:profiles/m:profile", NS))


def _central_excluded_artifacts(pom_root):
    excluded = set()
    plugin_paths = [
        "m:build/m:plugins/m:plugin",
        "m:build/m:pluginManagement/m:plugins/m:plugin",
        "m:profiles/m:profile/m:build/m:plugins/m:plugin",
        "m:profiles/m:profile/m:build/m:pluginManagement/m:plugins/m:plugin",
    ]
    for path in plugin_paths:
        for plugin in pom_root.findall(path, NS):
            if _text(plugin, "m:artifactId") != "central-publishing-maven-plugin":
                continue
            for entry in plugin.findall("m:configuration/m:excludeArtifacts/m:excludeArtifact", NS):
                if entry.text and entry.text.strip():
                    excluded.add(entry.text.strip())
    return excluded


def _effective_deploy_skip(pom_root, inherited_skip=False, central_profile_active=False):
    skip = inherited_skip
    prop = _text(pom_root, "m:properties/m:maven.deploy.skip")
    if prop in ("true", "false"):
        skip = prop == "true"
    if central_profile_active:
        for profile in pom_root.findall("m:profiles/m:profile", NS):
            if _text(profile, "m:id") == "central-publishing":
                pprop = _text(profile, "m:properties/m:maven.deploy.skip")
                if pprop in ("true", "false"):
                    skip = pprop == "true"
    return skip


def _plugin_skip_publishing(pom_root):
    for path in (
        "m:build/m:plugins/m:plugin",
        "m:profiles/m:profile/m:build/m:plugins/m:plugin",
    ):
        for plugin in pom_root.findall(path, NS):
            if _text(plugin, "m:artifactId") == "central-publishing-maven-plugin":
                if _text(plugin, "m:configuration/m:skipPublishing") == "true":
                    return True
    return False


def parse_reactor_coordinates(repo_root, pom_relpath="pom.xml"):
    """Walk a Maven reactor POM tree and resolve publishable coordinates using Maven <parent> inheritance."""
    root_pom_path = (Path(repo_root) / pom_relpath).resolve()
    root_el = ET.parse(root_pom_path).getroot()
    has_profile = _has_central_publishing_profile(root_el)
    excluded = _central_excluded_artifacts(root_el)

    poms_by_path = {}
    poms_by_artifact = {}
    order = []

    def discover(pom_path):
        resolved = pom_path.resolve()
        require(resolved not in poms_by_path, f"duplicate module POM in reactor: {resolved}")
        el = ET.parse(resolved).getroot()
        artifact = _text(el, "m:artifactId")
        require(bool(artifact), f"missing artifactId in {resolved}")
        node = {
            "path": resolved,
            "el": el,
            "artifactId": artifact,
            "parentArtifactId": _text(el, "m:parent/m:artifactId"),
            "parentRelativePath": _text(el, "m:parent/m:relativePath", "../pom.xml"),
        }
        poms_by_path[resolved] = node
        poms_by_artifact[artifact] = node
        order.append(node)
        for mod in el.findall("m:modules/m:module", NS):
            if mod.text and mod.text.strip():
                child_dir = resolved.parent / mod.text.strip()
                child_pom = child_dir / "pom.xml" if child_dir.is_dir() else child_dir
                discover(child_pom)

    discover(root_pom_path)

    cache = {}

    def resolve_node(node):
        key = node["path"]
        if key in cache:
            return cache[key]
        el = node["el"]
        parent_node = None
        if node["parentArtifactId"]:
            rel_candidate = (node["path"].parent / node["parentRelativePath"]).resolve() if node["parentRelativePath"] else None
            if rel_candidate and rel_candidate.is_dir():
                rel_candidate = (rel_candidate / "pom.xml").resolve()
            if rel_candidate in poms_by_path:
                parent_node = poms_by_path[rel_candidate]
            elif node["parentArtifactId"] in poms_by_artifact:
                parent_node = poms_by_artifact[node["parentArtifactId"]]
        parent_resolved = resolve_node(parent_node) if parent_node is not None else {
            "groupId": _text(el, "m:parent/m:groupId"),
            "version": _text(el, "m:parent/m:version"),
            "deploySkip": False,
        }
        group = _text(el, "m:groupId") or _text(el, "m:parent/m:groupId") or parent_resolved["groupId"]
        version = _text(el, "m:version") or _text(el, "m:parent/m:version") or parent_resolved["version"]
        packaging = _text(el, "m:packaging", "jar") or "jar"
        deploy_skip = _effective_deploy_skip(el, parent_resolved["deploySkip"], central_profile_active=has_profile)
        if _plugin_skip_publishing(el):
            deploy_skip = True
        resolved = {
            "groupId": group,
            "artifactId": node["artifactId"],
            "version": version,
            "packaging": packaging,
            "deploySkip": deploy_skip,
        }
        cache[key] = resolved
        return resolved

    root_resolved = resolve_node(poms_by_path[root_pom_path])
    require(bool(root_resolved["groupId"]), f"missing groupId in {root_pom_path}")
    require(bool(root_resolved["version"]), f"missing version in {root_pom_path}")

    publishable = []
    skipped = set(excluded)
    for node in order:
        info = resolve_node(node)
        if info["deploySkip"] or info["artifactId"] in excluded:
            skipped.add(info["artifactId"])
        else:
            src_java_dir = node["path"].parent / "src/main/java"
            has_java_sources = src_java_dir.is_dir() and any(src_java_dir.rglob("*.java"))
            publishable.append({
                "groupId": info["groupId"],
                "artifactId": info["artifactId"],
                "version": info["version"],
                "packaging": info["packaging"],
                "hasJavaSources": has_java_sources,
            })

    return {
        "version": root_resolved["version"],
        "hasCentralProfile": has_profile,
        "publishable": publishable,
        "excluded": sorted(skipped),
    }


def verify_component_pom_pins(root_pom, component, selected, config):
    """Ensure a checked-out component POM matches the exact manifest version and upstream pins."""
    el = ET.parse(root_pom).getroot()
    expected_version = selected["components"][component]["mavenVersion"]
    actual_version = _text(el, "m:version")
    require(actual_version == expected_version, f"{component} POM version {actual_version!r} != {expected_version!r}")
    require(release.VERSION.fullmatch(actual_version), f"{component} POM version must be a plain stable release: {actual_version!r}")
    props = el.find("m:properties", NS)
    mapping = config["components"][component]["consumerVersionProperties"]
    if mapping:
        require(props is not None, f"{component} root POM is missing <properties>")
        for upstream, prop_name in mapping.items():
            found = props.findall(f"m:{prop_name}", NS)
            expected_dep = selected["components"][upstream]["mavenVersion"]
            actual_dep = found[0].text.strip() if len(found) == 1 and found[0].text else None
            require(
                len(found) == 1 and actual_dep == expected_dep,
                f"{component} POM property {prop_name}={actual_dep!r} does not match selected {upstream} version {expected_dep!r}",
            )


def coordinate_key(coordinate):
    group, artifact, packaging = coordinate.split(":")
    return f"{group}:{artifact}:{'jar' if packaging == 'maven-plugin' else packaging}"


def verify_allowed_coordinates(component, reactor_info, config):
    """Ensure every publishable reactor coordinate is allowed and no non-excluded allowed coordinate is missing."""
    allowed_keys = {
        coordinate_key(coord): coord
        for coord in config["components"][component]["allowedCoordinates"]
    }
    excluded = set(reactor_info["excluded"])
    seen_keys = set()
    for item in reactor_info["publishable"]:
        coord = f"{item['groupId']}:{item['artifactId']}:{item['packaging']}"
        key = coordinate_key(coord)
        require(key in allowed_keys, f"{component} produces undeclared publishable coordinate: {coord}")
        require(key not in seen_keys, f"{component} produces duplicate coordinate: {coord}")
        seen_keys.add(key)
    for key, coord in sorted(allowed_keys.items()):
        artifact_id = coord.split(":")[1]
        if artifact_id in excluded:
            continue
        require(key in seen_keys, f"{component} did not produce expected publishable coordinate: {coord}")


def expected_base_files(artifact):
    """Return the exact base artifact filenames required by Maven Central for one coordinate."""
    stem = f"{artifact['artifactId']}-{artifact['version']}"
    packaging = artifact["packaging"]
    if packaging == "pom":
        return [f"{stem}.pom"]
    ext = "jar" if packaging == "maven-plugin" else packaging
    files = [
        f"{stem}.pom",
        f"{stem}.{ext}",
        f"{stem}-sources.jar",
    ]
    if artifact.get("hasJavaSources", True):
        files.append(f"{stem}-javadoc.jar")
    return files


def verify_gpg_signature(sig_path, file_path):
    """Verify a detached GPG ASCII-armored signature against its target file."""
    proc = subprocess.run(
        ["gpg", "--batch", "--verify", str(sig_path), str(file_path)],
        capture_output=True,
        text=True,
    )
    require(proc.returncode == 0, f"GPG signature verification failed for {file_path.name}: {proc.stderr.strip()}")


def collect_artifact_entries(artifacts, repository, require_signatures=True, verify_signature=verify_gpg_signature):
    """Collect exact Central Portal bundle entries (.pom/.jar/-sources/-javadoc + .asc + .md5 + .sha1)."""
    repo = Path(repository)
    entries = {}
    for artifact in artifacts:
        rel_dir = Path(*artifact["groupId"].split("."), artifact["artifactId"], artifact["version"])
        src_dir = repo / rel_dir
        require(src_dir.is_dir(), f"staged artifact directory missing: {src_dir}")
        base_files = list(expected_base_files(artifact))
        if artifact["packaging"] != "pom" and not artifact.get("hasJavaSources", True):
            optional_javadoc = f"{artifact['artifactId']}-{artifact['version']}-javadoc.jar"
            if (src_dir / optional_javadoc).is_file():
                base_files.append(optional_javadoc)
        for name in base_files:
            src_file = src_dir / name
            require(src_file.is_file() and src_file.stat().st_size > 0, f"missing or empty staged release file: {src_file}")
            content = src_file.read_bytes()
            rel_path = (rel_dir / name).as_posix()
            require(rel_path not in entries, f"duplicate bundle archive path collision: {rel_path}")
            entries[rel_path] = content
            # Central Portal requires raw lowercase hex checksums without filenames, only for base artifacts (not .asc).
            md5_path = f"{rel_path}.md5"
            sha1_path = f"{rel_path}.sha1"
            require(md5_path not in entries and sha1_path not in entries, f"duplicate checksum path collision: {rel_path}")
            entries[md5_path] = hashlib.md5(content).hexdigest().encode("ascii")
            entries[sha1_path] = hashlib.sha1(content).hexdigest().encode("ascii")
            if require_signatures:
                sig_file = src_dir / f"{name}.asc"
                require(sig_file.is_file() and sig_file.stat().st_size > 0, f"missing GPG signature: {sig_file}")
                verify_signature(sig_file, src_file)
                asc_path = f"{rel_path}.asc"
                require(asc_path not in entries, f"duplicate signature path collision: {asc_path}")
                entries[asc_path] = sig_file.read_bytes()
    return entries


def verify_bom_closure(selected, config, bom_pom, staged_paths, central_exists=release.available):
    """Ensure every coordinate managed by framework/bom/pom.xml is either in the bundle or already on Central."""
    for artifact in release.coordinates(selected, config, bom_pom):
        rel_dir = Path(*artifact["groupId"].split("."), artifact["artifactId"], artifact["version"])
        expected_rel = [(rel_dir / name).as_posix() for name in release.artifact_files(artifact)]
        in_bundle = [path in staged_paths for path in expected_rel]
        if all(in_bundle):
            continue
        require(not any(in_bundle), f"partial bundle staging for BOM coordinate {artifact['groupId']}:{artifact['artifactId']}:{artifact['version']}")
        on_central = [central_exists(release.artifact_url(artifact, name)) for name in release.artifact_files(artifact)]
        require(
            all(on_central),
            f"BOM-managed coordinate is neither in combined bundle nor available on Central: "
            f"{artifact['groupId']}:{artifact['artifactId']}:{artifact['version']}",
        )


def write_deterministic_zip(entries, destination):
    """Write entries in canonical sorted order with fixed timestamps and return bundle manifest metadata."""
    dest = Path(destination)
    dest.parent.mkdir(parents=True, exist_ok=True)
    file_records = []
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for rel_path in sorted(entries):
            require(not rel_path.startswith("/") and ".." not in Path(rel_path).parts, f"unsafe archive path: {rel_path}")
            require("maven-metadata" not in Path(rel_path).name, f"unexpected metadata file in bundle: {rel_path}")
            data = entries[rel_path]
            info = zipfile.ZipInfo(rel_path, date_time=ZIP_FIXED_DATE_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            archive.writestr(info, data)
            file_records.append({
                "path": rel_path,
                "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            })
    bundle_bytes = dest.read_bytes()
    return {
        "bundlePath": str(dest),
        "bundleSize": len(bundle_bytes),
        "bundleSha256": hashlib.sha256(bundle_bytes).hexdigest(),
        "totalFiles": len(file_records),
        "totalUncompressedBytes": sum(r["size"] for r in file_records),
        "files": file_records,
    }


def checkout_component(repository, sha, destination, token=None):
    """Check out an exact immutable commit SHA of a repository."""
    dest = Path(destination)
    if (dest / ".git").exists():
        head = subprocess.check_output(["git", "-C", str(dest), "rev-parse", "HEAD"], text=True).strip()
        if head == sha:
            return dest
        subprocess.run(["git", "-C", str(dest), "fetch", "--depth=1", "origin", sha], check=True)
        subprocess.run(["git", "-C", str(dest), "checkout", "--detach", sha], check=True)
        return dest
    dest.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(dest), "init", "-q"], check=True)
    url = f"https://github.com/{repository}.git"
    env = dict(os.environ)
    extra = []
    if token:
        basic = base64.b64encode(f"x-access-token:{token}".encode()).decode("ascii")
        extra = ["-c", f"http.https://github.com/.extraheader=AUTHORIZATION: basic {basic}"]
    subprocess.run(["git", "-C", str(dest), "remote", "add", "origin", url], check=True)
    subprocess.run(["git", "-C", str(dest), *extra, "fetch", "--depth=1", "origin", sha], check=True, env=env)
    subprocess.run(["git", "-C", str(dest), "checkout", "--detach", sha], check=True)
    actual = subprocess.check_output(["git", "-C", str(dest), "rev-parse", "HEAD"], text=True).strip()
    require(actual == sha, f"checked-out SHA {actual} != expected {sha} for {repository}")
    return dest


def run_maven_install(project_dir, maven_repo, java_home, has_central_profile, skip_gpg, pom_file=None, skip_tests=True, extra_args=None):
    """Run a repository's canonical Maven install into the isolated repository."""
    mvnw = Path(project_dir) / "mvnw"
    cmd = [str(mvnw), "-B"]
    if pom_file is not None:
        cmd.extend(["-f", str(pom_file)])
    cmd.extend(["clean", "install"])
    if has_central_profile:
        cmd.append("-Pcentral-publishing")
    if skip_tests:
        cmd.append("-DskipTests")
    cmd.append(f"-Dgpg.skip={'true' if skip_gpg else 'false'}")
    if extra_args:
        cmd.extend(extra_args)
    cmd.extend(["--no-transfer-progress", f"-Dmaven.repo.local={Path(maven_repo).resolve()}"])
    env = dict(os.environ)
    if java_home:
        env["JAVA_HOME"] = str(java_home)
        env["PATH"] = f"{Path(java_home) / 'bin'}:{env.get('PATH', '')}"
    subprocess.run(cmd, cwd=str(project_dir), env=env, check=True)


def stage_release(
    manifest_path,
    sources_dir,
    maven_repo,
    output_dir,
    java21_home=None,
    java25_home=None,
    components_only=False,
    skip_gpg=False,
    verify_tags=True,
    run_tests=False,
    github_token=None,
    exists=release.available,
    verify_signature=verify_gpg_signature,
):
    """Build unpublished new components in dependency order and assemble one combined Central bundle."""
    config = release.load(ROOT / "system-tests/components.yml")
    manifest = release.load(manifest_path)
    selected = release.selection(manifest, config)
    previous = None
    if selected.get("previousVersion") is not None:
        previous = release.selection(release.load(ROOT / "releases" / f"{selected['previousVersion']}.json"), config)
    release.validate_previous(selected, previous)
    if verify_tags:
        release.verify_source_tags(selected)

    bom_pom = ROOT / "framework/bom/pom.xml"
    bom_artifacts = release.coordinates(selected, config, bom_pom)
    planned = release.plan(selected, config)
    pending = release.pending_publications(planned, bom_artifacts, exists=exists)

    maven_repo = Path(maven_repo).resolve()
    maven_repo.mkdir(parents=True, exist_ok=True)
    sources_dir = Path(sources_dir).resolve()
    sources_dir.mkdir(parents=True, exist_ok=True)
    output_dir = Path(output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    all_entries = {}
    bundled_components = {}

    for component in pending["publishComponents"]:
        pin = selected["components"][component]
        comp_cfg = config["components"][component]
        comp_dir = checkout_component(pin["repository"], pin["sha"], sources_dir / component, token=github_token)
        verify_component_pom_pins(comp_dir / "pom.xml", component, selected, config)
        reactor_info = parse_reactor_coordinates(comp_dir)
        verify_allowed_coordinates(component, reactor_info, config)
        java_home = java25_home if comp_cfg["buildJavaVersion"] == 25 else java21_home
        extra_args = []
        if component == "compiler":
            census = "true" if os.environ.get("CENSUS_RELEASE_APPROVED") == "true" else "false"
            extra_args.append(f"-Dtpf.census.release={census}")
        run_maven_install(
            comp_dir,
            maven_repo,
            java_home=java_home,
            has_central_profile=reactor_info["hasCentralProfile"],
            skip_gpg=skip_gpg,
            skip_tests=not run_tests,
            extra_args=extra_args,
        )
        if not components_only:
            comp_entries = collect_artifact_entries(
                reactor_info["publishable"],
                maven_repo,
                require_signatures=not skip_gpg,
                verify_signature=verify_signature,
            )
            for path, data in comp_entries.items():
                require(path not in all_entries, f"cross-component path collision for {component}: {path}")
                all_entries[path] = data
            bundled_components[component] = {
                "repository": pin["repository"],
                "sha": pin["sha"],
                "mavenVersion": pin["mavenVersion"],
                "coordinates": [f"{a['groupId']}:{a['artifactId']}:{a['packaging']}" for a in reactor_info["publishable"]],
                "fileCount": len(comp_entries),
            }

    if components_only:
        summary = {
            "schemaVersion": 1,
            "mode": "components-only",
            "productVersion": selected["productVersion"],
            "builtComponents": pending["publishComponents"],
            "alreadyPublishedComponents": pending["alreadyPublishedComponents"],
            "reusedComponents": pending["reuseComponents"],
        }
        (output_dir / "staged-components.json").write_text(json.dumps(summary, indent=2) + "\n")
        return summary

    # Build and verify coordinator (framework-parent + pipelineframework-bom).
    release.verify_bom_pins(selected, config, ROOT / "pom.xml")
    subprocess.run(
        [
            "node",
            str(ROOT / "scripts/verify-framework-publication.mjs"),
            str(maven_repo),
            "--staged-repository",
            str(maven_repo),
        ],
        cwd=str(ROOT),
        check=True,
    )
    framework_reactor = parse_reactor_coordinates(ROOT, "framework/pom.xml")
    require(
        framework_reactor["version"] == selected["productVersion"],
        f"framework/pom.xml version {framework_reactor['version']!r} != {selected['productVersion']!r}",
    )
    public_manifest = release.load(ROOT / "framework/public-artifacts.json")
    expected_coord_artifacts = [
        {
            "groupId": public_manifest["groupId"],
            "artifactId": entry["artifactId"],
            "version": selected["productVersion"],
            "packaging": entry.get("packaging", "jar"),
        }
        for entry in public_manifest["publicArtifacts"]
    ]
    actual_coord_ids = {a["artifactId"] for a in framework_reactor["publishable"]}
    expected_coord_ids = {a["artifactId"] for a in expected_coord_artifacts}
    require(
        actual_coord_ids == expected_coord_ids,
        f"coordinator publishable artifacts {sorted(actual_coord_ids)} != public-artifacts.json {sorted(expected_coord_ids)}",
    )
    run_maven_install(
        ROOT,
        maven_repo,
        java_home=java21_home,
        has_central_profile=True,
        skip_gpg=skip_gpg,
        pom_file=ROOT / "framework/pom.xml",
        skip_tests=True,
    )
    coord_entries = collect_artifact_entries(
        expected_coord_artifacts,
        maven_repo,
        require_signatures=not skip_gpg,
        verify_signature=verify_signature,
    )
    for path, data in coord_entries.items():
        require(path not in all_entries, f"coordinator path collision: {path}")
        all_entries[path] = data

    verify_bom_closure(selected, config, bom_pom, set(all_entries), central_exists=exists)

    bundle_path = output_dir / f"tpf-{selected['productVersion']}-central-bundle.zip"
    zip_meta = write_deterministic_zip(all_entries, bundle_path)
    bundle_manifest = {
        "schemaVersion": 1,
        "productVersion": selected["productVersion"],
        "previousVersion": selected["previousVersion"],
        "signed": not skip_gpg,
        "bundledComponents": bundled_components,
        "alreadyPublishedComponents": pending["alreadyPublishedComponents"],
        "reusedComponents": pending["reuseComponents"],
        "coordinatorArtifacts": [f"{a['groupId']}:{a['artifactId']}:{a['packaging']}:{a['version']}" for a in expected_coord_artifacts],
        **zip_meta,
    }
    manifest_out = output_dir / "central-bundle-manifest.json"
    manifest_out.write_text(json.dumps(bundle_manifest, indent=2) + "\n")
    return bundle_manifest


def build_multipart_bundle(bundle_path, field_name="bundle"):
    """Encode a bundle ZIP into a multipart/form-data payload using only Python stdlib."""
    boundary = f"----tpf-central-{uuid.uuid4().hex}"
    filename = Path(bundle_path).name
    payload = Path(bundle_path).read_bytes()
    header = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{field_name}"; filename="{filename}"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n"
    ).encode("utf-8")
    footer = f"\r\n--{boundary}--\r\n".encode("utf-8")
    return boundary, header + payload + footer


def portal_auth_header(username, password):
    require(bool(username) and bool(password), "CENTRAL_USERNAME and CENTRAL_PASSWORD are required for Central upload")
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return f"Bearer {token}"


def _http_request(url, method="POST", headers=None, data=None, timeout=300):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", errors="replace")
        err.close()
        raise ValueError(f"Central Portal HTTP {err.code} for {url}: {body}") from err


def _primary_visibility_paths(bundle_manifest):
    """Return all POM and primary binary JAR paths that must become visible on Maven Central."""
    return [
        f["path"]
        for f in bundle_manifest["files"]
        if f["path"].endswith(".pom")
        or (f["path"].endswith(".jar") and not f["path"].endswith(("-sources.jar", "-javadoc.jar")))
    ]


def expected_release_visibility_paths(manifest_path):
    """Compute primary Central paths for all new components and coordinator public artifacts from a release manifest."""
    config = release.load(ROOT / "system-tests/components.yml")
    selected = release.selection(release.load(manifest_path), config)
    paths = []
    for artifact in release.coordinates(selected, config, ROOT / "framework/bom/pom.xml"):
        if selected["components"][artifact["component"]]["release"] != "new":
            continue
        rel_dir = Path(*artifact["groupId"].split("."), artifact["artifactId"], artifact["version"])
        for name in release.artifact_files(artifact):
            paths.append((rel_dir / name).as_posix())
    new_components = {k for k, v in selected["components"].items() if v["release"] == "new"}
    for parent in release.staged_parent_coordinates(selected, config, new_components):
        rel_dir = Path(*parent["groupId"].split("."), parent["artifactId"], parent["version"])
        for name in release.artifact_files(parent):
            paths.append((rel_dir / name).as_posix())
    public_manifest = release.load(ROOT / "framework/public-artifacts.json")
    for entry in public_manifest["publicArtifacts"]:
        art = {
            "groupId": public_manifest["groupId"],
            "artifactId": entry["artifactId"],
            "version": selected["productVersion"],
            "packaging": entry.get("packaging", "jar"),
        }
        rel_dir = Path(*art["groupId"].split("."), art["artifactId"], art["version"])
        for name in release.artifact_files(art):
            paths.append((rel_dir / name).as_posix())
    return selected["productVersion"], sorted(set(paths))


def reconcile_before_upload(bundle_manifest, exists=release.available):
    """Prevent duplicate uploads by checking whether any primary artifact in the bundle is already published on Central."""
    primary_paths = _primary_visibility_paths(bundle_manifest)
    require(bool(primary_paths), "bundle manifest contains no publishable artifacts")
    published = [path for path in primary_paths if exists(release.CENTRAL + path)]
    if not published:
        return "not_published"
    if len(published) == len(primary_paths):
        return "already_published"
    raise ValueError(
        f"partial Central publication detected ({len(published)}/{len(primary_paths)} primary files already live, e.g. {published[0]}); "
        "reconcile or resume the existing deployment ID rather than uploading a second bundle"
    )


def upload_and_wait(
    bundle_path,
    bundle_manifest,
    output_record,
    username=None,
    password=None,
    publishing_type="AUTOMATIC",
    resume_deployment_id=None,
    dry_run=False,
    poll_interval=10,
    wait_max_time=7200,
    verify_central=True,
    central_wait_max=1800,
    http_call=_http_request,
    exists=release.available,
    sleep=time.sleep,
    visibility_paths=None,
    product_version_override=None,
):
    """Upload one combined Central bundle (or resume an existing deployment ID) and wait until PUBLISHED."""
    deployment_id = (resume_deployment_id or "").strip() or None
    record_path = Path(output_record)
    record_path.parent.mkdir(parents=True, exist_ok=True)
    product_version = product_version_override or bundle_manifest["productVersion"]

    if deployment_id is None:
        require(bundle_manifest is not None and bundle_path is not None, "bundle and bundle_manifest are required unless resuming a deployment ID")
        require(bundle_manifest.get("signed") is True or dry_run, "refusing to upload an unsigned bundle to Maven Central")
        bundle_file = Path(bundle_path)
        require(bundle_file.is_file() and bundle_file.stat().st_size > 0, f"missing or empty bundle ZIP: {bundle_file}")
        actual_sha = hashlib.sha256(bundle_file.read_bytes()).hexdigest()
        require(actual_sha == bundle_manifest["bundleSha256"], "bundle SHA-256 does not match central-bundle-manifest.json")

        if dry_run:
            record = {
                "schemaVersion": 1,
                "mode": "dry-run",
                "productVersion": product_version,
                "bundleSha256": actual_sha,
                "totalFiles": bundle_manifest["totalFiles"],
                "bundleSize": bundle_manifest["bundleSize"],
                "deploymentId": None,
                "deploymentState": "DRY_RUN_VALIDATED",
            }
            record_path.write_text(json.dumps(record, indent=2) + "\n")
            return record

    auth = portal_auth_header(username, password)
    bundle_sha = bundle_manifest["bundleSha256"] if bundle_manifest else None

    if deployment_id is None:
        state = reconcile_before_upload(bundle_manifest, exists=exists)
        if state == "already_published":
            record = {
                "schemaVersion": 1,
                "mode": "reconciled",
                "productVersion": product_version,
                "bundleSha256": bundle_sha,
                "deploymentId": None,
                "deploymentState": "ALREADY_PUBLISHED",
            }
            record_path.write_text(json.dumps(record, indent=2) + "\n")
            return record

        boundary, body = build_multipart_bundle(bundle_path)
        query = urllib.parse.urlencode({"name": f"tpf-{product_version}", "publishingType": publishing_type})
        url = f"{CENTRAL_PORTAL_API}/upload?{query}"
        status, raw = http_call(
            url,
            method="POST",
            headers={
                "Authorization": auth,
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            data=body,
        )
        require(200 <= status < 300, f"unexpected Central upload status {status}")
        deployment_id = raw.decode("utf-8").strip().strip('"')
        require(bool(deployment_id), "Central Portal upload returned an empty deploymentId")
        record = {
            "schemaVersion": 1,
            "mode": "uploaded",
            "productVersion": product_version,
            "bundleSha256": bundle_sha,
            "deploymentId": deployment_id,
            "deploymentState": "PENDING",
            "centralVisible": False,
            "uploadedAt": datetime.now(timezone.utc).isoformat(),
        }
        record_path.write_text(json.dumps(record, indent=2) + "\n")

    deadline = time.monotonic() + wait_max_time
    status_url = f"{CENTRAL_PORTAL_API}/status?{urllib.parse.urlencode({'id': deployment_id})}"
    last_payload = {}
    while True:
        _, raw = http_call(status_url, method="POST", headers={"Authorization": auth}, data=b"")
        last_payload = json.loads(raw.decode("utf-8"))
        dep_state = last_payload.get("deploymentState", "")
        if dep_state in TERMINAL_FAILURE_STATES:
            raise ValueError(f"Central deployment {deployment_id} failed ({dep_state}): {json.dumps(last_payload)}")
        if dep_state == "PUBLISHED" or (publishing_type == "USER_MANAGED" and dep_state == "VALIDATED"):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for Central deployment {deployment_id}; last state={dep_state!r}")
        sleep(poll_interval)

    # Persist the confirmed Portal terminal state BEFORE waiting on CDN mirror propagation.
    published_record = {
        "schemaVersion": 1,
        "mode": "resumed" if resume_deployment_id else "uploaded",
        "productVersion": product_version,
        "bundleSha256": bundle_sha,
        "deploymentId": deployment_id,
        "deploymentState": last_payload.get("deploymentState"),
        "purls": last_payload.get("purls", []),
        "centralVisible": False,
        "publishedAt": datetime.now(timezone.utc).isoformat(),
    }
    record_path.write_text(json.dumps(published_record, indent=2) + "\n")

    if verify_central and last_payload.get("deploymentState") == "PUBLISHED":
        check_paths = visibility_paths if visibility_paths is not None else _primary_visibility_paths(bundle_manifest)
        sync_deadline = time.monotonic() + central_wait_max
        while True:
            missing = [p for p in check_paths if not exists(release.CENTRAL + p)]
            if not missing:
                break
            if time.monotonic() >= sync_deadline:
                raise TimeoutError(
                    f"Central deployment {deployment_id} is PUBLISHED, but {len(missing)} artifact(s) are not yet visible on repo1 "
                    f"(e.g. {missing[0]})"
                )
            sleep(poll_interval)
        published_record["centralVisible"] = True
        published_record["completedAt"] = datetime.now(timezone.utc).isoformat()
        record_path.write_text(json.dumps(published_record, indent=2) + "\n")

    return published_record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    stage_p = sub.add_parser("stage", help="Build unpublished components in dependency order and pack one Central bundle")
    stage_p.add_argument("--manifest", type=Path, required=True)
    stage_p.add_argument("--sources", type=Path, required=True)
    stage_p.add_argument("--maven-repository", type=Path, required=True)
    stage_p.add_argument("--output", type=Path, required=True)
    stage_p.add_argument("--java21-home", type=Path)
    stage_p.add_argument("--java25-home", type=Path)
    stage_p.add_argument("--components-only", action="store_true")
    stage_p.add_argument("--skip-gpg", action="store_true")
    stage_p.add_argument("--no-verify-tags", action="store_true")
    stage_p.add_argument("--run-tests", action="store_true")

    upload_p = sub.add_parser("upload", help="Upload one combined Central bundle or resume an existing deployment ID")
    upload_p.add_argument("--bundle", type=Path)
    upload_p.add_argument("--bundle-manifest", type=Path)
    upload_p.add_argument("--release-manifest", type=Path, help="Release manifest used for visibility verification when resuming without restaging")
    upload_p.add_argument("--output", type=Path, required=True)
    upload_p.add_argument("--publishing-type", choices=["AUTOMATIC", "USER_MANAGED"], default="AUTOMATIC")
    upload_p.add_argument("--resume-deployment-id", default="")
    upload_p.add_argument("--dry-run", action="store_true")
    upload_p.add_argument("--poll-interval", type=int, default=10)
    upload_p.add_argument("--wait-max-time", type=int, default=7200)
    upload_p.add_argument("--skip-central-verify", action="store_true")

    args = parser.parse_args()
    if args.command == "stage":
        result = stage_release(
            manifest_path=args.manifest,
            sources_dir=args.sources,
            maven_repo=args.maven_repository,
            output_dir=args.output,
            java21_home=args.java21_home,
            java25_home=args.java25_home,
            components_only=args.components_only,
            skip_gpg=args.skip_gpg,
            verify_tags=not args.no_verify_tags,
            run_tests=args.run_tests,
            github_token=os.environ.get("SOURCE_TOKEN") or os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN"),
        )
        print(json.dumps({k: v for k, v in result.items() if k != "files"}, indent=2))
    else:
        bundle_manifest = release.load(args.bundle_manifest) if args.bundle_manifest else None
        vis_paths = None
        product_version_override = None
        if args.resume_deployment_id and bundle_manifest is None:
            require(args.release_manifest is not None, "resuming without --bundle-manifest requires --release-manifest")
            product_version_override, vis_paths = expected_release_visibility_paths(args.release_manifest)
        result = upload_and_wait(
            bundle_path=args.bundle,
            bundle_manifest=bundle_manifest,
            output_record=args.output,
            username=os.environ.get("CENTRAL_USERNAME"),
            password=os.environ.get("CENTRAL_PASSWORD"),
            publishing_type=args.publishing_type,
            resume_deployment_id=args.resume_deployment_id or None,
            dry_run=args.dry_run,
            poll_interval=args.poll_interval,
            wait_max_time=args.wait_max_time,
            verify_central=not args.skip_central_verify,
            visibility_paths=vis_paths,
            product_version_override=product_version_override,
        )
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
