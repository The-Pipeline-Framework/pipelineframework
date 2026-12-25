import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import {
  canonicalJson,
  nextBaseline,
  overlayBaseline,
  parseCandidateVersion,
  readJson,
  reconcileMainCandidates,
  selectPostMergeSuites,
  selectSuites,
  sha256File,
  shardMatrix,
  suiteMatrix,
  validateBaseline,
  validateCandidateEvent,
  validateCandidateManifest,
  validateComponentsConfig,
  validateEventAgainstManifest,
  validateGitHubProvenance,
  validatePolicy,
  validateResolvedCandidateHeads
} from '../scripts/lib/contracts.mjs';

const execFileAsync = promisify(execFile);

const root = new URL('../', import.meta.url);
const config = validateComponentsConfig(await readJson(new URL('components.yml', root)));
const policy = validatePolicy(await readJson(new URL('policy.yml', root)), config);
const sha = 'abcdef1234567890abcdef1234567890abcdef12';
const otherSha = '1234567890abcdef1234567890abcdef12345678';
const digest = `sha256:${'a'.repeat(64)}`;

function manifest(overrides = {}) {
  const candidateVersion = '26.9.4-pr.42.abcdef123456';
  return {
    schemaVersion: 1,
    repository: 'The-Pipeline-Framework/pipelineframework-blocks',
    component: 'blocks',
    sourceSha: sha,
    pullRequestNumber: 42,
    candidateVersion,
    provenance: {
      build: {
        repository: 'The-Pipeline-Framework/pipelineframework-blocks',
        runId: 122,
        runAttempt: 1,
        workflowPath: '.github/workflows/tpf-candidate-build.yml',
        event: 'pull_request'
      },
      publication: {
        repository: 'The-Pipeline-Framework/pipelineframework-blocks',
        runId: 123,
        runAttempt: 1,
        workflowPath: '.github/workflows/tpf-candidate-publish.yml',
        event: 'workflow_run'
      }
    },
    mavenArtifacts: config.components.blocks.allowedCoordinates.map((coordinate) => {
      const [groupId, artifactId, packaging] = coordinate.split(':');
      const extension = packaging === 'maven-plugin' ? 'jar' : packaging;
      const primary = `${artifactId}-${candidateVersion}.${extension}`;
      const pom = `${artifactId}-${candidateVersion}.pom`;
      return {
        groupId,
        artifactId,
        version: candidateVersion,
        packaging,
        files: [...new Set([primary, pom])].map((name) => ({name, sha256: 'b'.repeat(64)}))
      };
    }),
    images: [],
    ...overrides
  };
}

function event(overrides = {}) {
  return {
    schema_version: 1,
    source_repository: 'The-Pipeline-Framework/pipelineframework-blocks',
    source_sha: sha,
    pull_request_number: 42,
    component: 'blocks',
    candidate_version: '26.9.4-pr.42.abcdef123456',
    publication_run_id: 123,
    manifest_sha256: 'c'.repeat(64),
    compatibility_set_id: null,
    ...overrides
  };
}

function mainManifest(overrides = {}) {
  const sourceSha = overrides.sourceSha ?? sha;
  const candidateVersion = `26.9.4-main.${sourceSha.slice(0, 12)}`;
  const candidate = manifest({
    sourceSha,
    pullRequestNumber: null,
    candidateVersion,
    provenance: {
      build: {
        repository: 'The-Pipeline-Framework/pipelineframework-blocks',
        runId: 122,
        runAttempt: 1,
        workflowPath: '.github/workflows/tpf-candidate-build.yml',
        event: 'push'
      },
      publication: {
        repository: 'The-Pipeline-Framework/pipelineframework-blocks',
        runId: 123,
        runAttempt: 1,
        workflowPath: '.github/workflows/tpf-candidate-publish.yml',
        event: 'workflow_run'
      }
    },
    ...overrides
  });
  candidate.mavenArtifacts = candidate.mavenArtifacts.map((artifact) => ({
    ...artifact,
    version: candidateVersion,
    files: artifact.files.map((file) => ({
      ...file,
      name: file.name.replace('26.9.4-pr.42.abcdef123456', candidateVersion)
    }))
  }));
  return candidate;
}

function baseline() {
  const components = Object.fromEntries(
    ['contracts', 'compiler', 'runtime', 'cli', 'connectors', 'blocks', 'expansions'].map((name, index) => [name, {
      repository: config.components[name].repository,
      sha: index % 2 === 0 ? sha : otherSha,
      mavenVersion: '26.9.3',
      manifestDigest: digest
    }])
  );
  const testHarnesses = Object.fromEntries(
    ['examples', 'references', 'csvPayments', 'ragTurnkey'].map((name, index) => [name, {
      repository: config.components[name].repository,
      sha: index % 2 === 0 ? otherSha : sha
    }])
  );
  return {schemaVersion: 1, revision: 7, generatedAt: '2026-09-23T00:00:00.000Z', components, testHarnesses, images: {}};
}

test('pre-CLI baseline is completed only by an exact current-main CLI candidate', () => {
  const previous = baseline();
  delete previous.components.cli;
  assert.throws(() => validateBaseline(previous, config), /missing required properties: cli/);
  assert.equal(validateBaseline(previous, config, {allowPreCli: true}), previous);
  const candidate = mainManifest({component: 'cli', repository: config.components.cli.repository});
  candidate.provenance.build.repository = candidate.repository;
  candidate.provenance.publication.repository = candidate.repository;
  candidate.mavenArtifacts = config.components.cli.allowedCoordinates.map((coordinate) => {
    const [groupId, artifactId, packaging] = coordinate.split(':');
    return {
      groupId, artifactId, packaging, version: candidate.candidateVersion,
      files: [...new Set(['pom', packaging])].map((extension) => ({
        name: `${artifactId}-${candidate.candidateVersion}.${extension}`, sha256: 'b'.repeat(64)
      }))
    };
  });
  const resolved = reconcileMainCandidates(previous, digest, [candidate], [digest], {cli: sha}, config);
  assert.equal(resolved.components.cli.sha, sha);
  assert.equal(resolved.components.cli.manifestDigest, digest);
  assert.deepEqual(resolved.components.contracts, previous.components.contracts);
  assert.equal(resolved.candidates[0].component, 'cli');
  assert.ok(selectSuites('cli', policy).includes('cli-verify'));
  const promoted = nextBaseline(previous, resolved, '2026-10-02T00:00:00Z');
  assert.equal(validateBaseline(promoted, config).components.cli.sha, sha);
  assert.throws(() => reconcileMainCandidates(previous, digest, [], [], {}, config), /missing required properties: cli/);
  assert.throws(() => reconcileMainCandidates(previous, digest, [candidate], [digest], {cli: otherSha}, config), /missing required properties: cli/);
  assert.throws(() => overlayBaseline(previous, digest, [mainManifest()], [digest], config), /missing required properties: cli/);
  const incomplete = structuredClone(previous);
  delete incomplete.components.runtime;
  assert.throws(() => validateBaseline(incomplete, config, {allowPreCli: true}), /runtime/);
});

test('configuration covers exactly the eleven extracted repositories', () => {
  assert.equal(Object.keys(config.components).length, 11);
  assert.equal(new Set(Object.values(config.components).map((component) => component.repository)).size, 11);
  assert.deepEqual(config.components.runtime.allowedCoordinates, [
    'org.pipelineframework:cache-plugin:jar',
    'org.pipelineframework:persistence-dynamodb-plugin:jar',
    'org.pipelineframework:persistence-mongodb-plugin:jar',
    'org.pipelineframework:persistence-plugin:jar',
    'org.pipelineframework:persistence-sql-plugin:jar',
    'org.pipelineframework:pipelineframework-aws-durable-coordination-deployment:jar',
    'org.pipelineframework:pipelineframework-aws-durable-coordination-host:jar',
    'org.pipelineframework:pipelineframework-aws-durable-coordination-model:jar',
    'org.pipelineframework:pipelineframework-aws-durable-coordination-parent:pom',
    'org.pipelineframework:pipelineframework-deployment:jar',
    'org.pipelineframework:pipelineframework-release-maven-plugin:jar',
    'org.pipelineframework:pipelineframework-release-producer:jar',
    'org.pipelineframework:pipelineframework-release-resolver:jar',
    'org.pipelineframework:pipelineframework-runtime-aws-deployment:jar',
    'org.pipelineframework:pipelineframework-runtime-aws:jar',
    'org.pipelineframework:pipelineframework-runtime-grpc-deployment:jar',
    'org.pipelineframework:pipelineframework-runtime-grpc:jar',
    'org.pipelineframework:pipelineframework-runtime-kafka:jar',
    'org.pipelineframework:pipelineframework-runtime-parent:pom',
    'org.pipelineframework:pipelineframework-runtime-release-resolver-deployment:jar',
    'org.pipelineframework:pipelineframework-runtime-release-resolver:jar',
    'org.pipelineframework:pipelineframework-spring-host-starter:jar',
    'org.pipelineframework:pipelineframework:jar',
    'org.pipelineframework:repository-plugin:jar'
  ]);
  assert.ok(
    config.components.connectors.allowedCoordinates.includes('org.pipelineframework:query-mongodb-connector:jar'),
    'connectors allowedCoordinates must include query-mongodb-connector'
  );
  assert.ok(
    config.components.connectors.allowedCoordinates.includes('org.pipelineframework:query-dynamodb-connector:jar'),
    'connectors allowedCoordinates must include query-dynamodb-connector'
  );
  assert.deepEqual(
    config.components.connectors.allowedCoordinates.filter((coordinate) => coordinate.includes(':decision-query-')),
    [
      'org.pipelineframework:decision-query-connector:jar',
      'org.pipelineframework:decision-query-jev-connector:jar'
    ]
  );
  assert.ok(
    config.components.connectors.allowedCoordinates.includes('org.pipelineframework:stripe-connector:jar'),
    'connectors allowedCoordinates must include stripe-connector'
  );
  assert.ok(
    config.components.connectors.allowedCoordinates.includes('org.pipelineframework:asyncapi-connector:jar'),
    'connectors allowedCoordinates must include asyncapi-connector'
  );
});

test('candidate identity binds PR number and full source SHA', () => {
  assert.deepEqual(parseCandidateVersion('26.9.4-pr.42.abcdef123456'), {
    baseVersion: '26.9.4', kind: 'pr', pullRequestNumber: 42, shortSha: 'abcdef123456'
  });
  assert.equal(validateCandidateEvent(event(), config).component, 'blocks');
  assert.throws(() => validateCandidateEvent(event({source_sha: otherSha}), config), /short SHA/);
  assert.throws(() => validateCandidateEvent(event({candidate_version: '26.10.1-SNAPSHOT'}), config), /does not match/);
});

test('candidate event rejects unknown repositories and extra properties', () => {
  assert.throws(() => validateCandidateEvent(event({source_repository: 'attacker/repository'}), config), /not an allowed/);
  assert.throws(() => validateCandidateEvent({...event(), suite_hints: []}, config), /unsupported properties/);
});

test('status target survives a malformed event only for an allowlisted repository and SHA', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-status-target-'));
  const path = join(directory, 'event.json');
  await writeFile(path, `${JSON.stringify(event({candidate_version: 'not-a-candidate'}))}\n`);
  const script = new URL('../scripts/extract-status-target.mjs', import.meta.url);
  const components = new URL('../components.yml', import.meta.url);
  const {stdout} = await execFileAsync(process.execPath, [script.pathname, '--components', components.pathname, '--event', path]);
  assert.deepEqual(JSON.parse(stdout), {
    repository: event().source_repository,
    repository_name: 'pipelineframework-blocks',
    source_sha: sha
  });

  await writeFile(path, `${JSON.stringify(event({source_repository: 'attacker/repository'}))}\n`);
  await assert.rejects(
    execFileAsync(process.execPath, [script.pathname, '--components', components.pathname, '--event', path]),
    /not an allowed repository/
  );
});

test('candidate manifest contains only owned immutable Maven coordinates', () => {
  assert.equal(validateCandidateManifest(manifest(), config).mavenArtifacts.length, config.components.blocks.allowedCoordinates.length);
  const historical = manifest();
  historical.mavenArtifacts.pop();
  assert.throws(() => validateCandidateManifest(historical, config), /omits coordinates required/);
  assert.equal(
    validateCandidateManifest(historical, config, {requireAllOwnedCoordinates: false}).mavenArtifacts.length,
    config.components.blocks.allowedCoordinates.length - 1
  );
  const foreign = manifest();
  foreign.mavenArtifacts[0].groupId = 'com.example';
  assert.throws(() => validateCandidateManifest(foreign, config), /not owned/);
  const floating = manifest();
  floating.mavenArtifacts[0].version = '26.10.1-SNAPSHOT';
  assert.throws(() => validateCandidateManifest(floating, config), /must equal candidateVersion/);
});

test('historical CLI manifests retain the resolver without allowing new CLI ownership', () => {
  const cli = manifest({
    repository: config.components.cli.repository,
    component: 'cli',
    mavenArtifacts: [{
      groupId: 'org.pipelineframework', artifactId: 'tpf-release-resolver', packaging: 'jar',
      version: '26.9.4-pr.42.abcdef123456',
      files: [{name: 'tpf-release-resolver-26.9.4-pr.42.abcdef123456.jar', sha256: 'a'.repeat(64)}]
    }]
  });
  cli.provenance.build.repository = cli.repository;
  cli.provenance.publication.repository = cli.repository;
  assert.throws(() => validateCandidateManifest(cli, config), /coordinate is not owned by cli/);
  assert.equal(validateCandidateManifest(cli, config, {requireAllOwnedCoordinates: false}).component, 'cli');
});

test('runtime candidates require the complete AWS Durable closure', () => {
  const runtime = manifest({
    repository: config.components.runtime.repository,
    component: 'runtime',
    mavenArtifacts: config.components.runtime.allowedCoordinates.map(coordinate => {
      const [groupId, artifactId, packaging] = coordinate.split(':');
      return {groupId, artifactId, packaging, version: '26.9.4-pr.42.abcdef123456',
        files: [...new Set(['pom', packaging])].map(extension => ({
          name: `${artifactId}-26.9.4-pr.42.abcdef123456.${extension}`, sha256: 'a'.repeat(64)
        }))};
    })
  });
  runtime.provenance.build.repository = runtime.repository;
  runtime.provenance.publication.repository = runtime.repository;
  assert.equal(validateCandidateManifest(runtime, config).mavenArtifacts.length, 24);
  const previousRuntimeSpring = structuredClone(runtime);
  previousRuntimeSpring.mavenArtifacts.push({
    groupId: 'org.pipelineframework',
    artifactId: 'pipelineframework-runtime-spring',
    packaging: 'jar',
    version: '26.9.4-pr.42.abcdef123456',
    files: ['pom', 'jar'].map(extension => ({
      name: `pipelineframework-runtime-spring-26.9.4-pr.42.abcdef123456.${extension}`,
      sha256: 'a'.repeat(64)
    }))
  });
  assert.throws(() => validateCandidateManifest(previousRuntimeSpring, config), /coordinate is not owned by runtime/);
  assert.equal(validateCandidateManifest(previousRuntimeSpring, config, {requireAllOwnedCoordinates: false}).component, 'runtime');
  const previousResolver = structuredClone(runtime);
  const resolver = previousResolver.mavenArtifacts.find(a => a.artifactId === 'pipelineframework-release-resolver');
  resolver.artifactId = 'tpf-release-resolver';
  resolver.files = resolver.files.map(file => ({
    ...file, name: file.name.replace('pipelineframework-release-resolver', 'tpf-release-resolver')
  }));
  assert.throws(() => validateCandidateManifest(previousResolver, config), /coordinate is not owned by runtime/);
  assert.equal(validateCandidateManifest(previousResolver, config, {requireAllOwnedCoordinates: false}).component, 'runtime');
  const aws = runtime.mavenArtifacts.filter(a => a.artifactId.startsWith('pipelineframework-aws-durable-'));
  assert.equal(aws.length, 4);
  for (const missing of aws) {
    const incomplete = {...runtime, mavenArtifacts: runtime.mavenArtifacts.filter(a => a !== missing)};
    assert.throws(() => validateCandidateManifest(incomplete, config), /omits coordinates required/);
    assert.equal(validateCandidateManifest(incomplete, config, {requireAllOwnedCoordinates: false}).component, 'runtime');
  }
});

test('connector catalog admits the complete conversation closure without loosening historical ownership', () => {
  const version = '26.10.1-pr.42.abcdef123456';
  const coordinate = 'org.pipelineframework:conversation-context-connector:jar';
  assert.ok(config.components.connectors.allowedCoordinates.includes(coordinate));
  const connector = manifest({
    repository: config.components.connectors.repository,
    component: 'connectors',
    candidateVersion: version,
    mavenArtifacts: config.components.connectors.allowedCoordinates.map(owned => {
      const [groupId, artifactId, packaging] = owned.split(':');
      return {groupId, artifactId, packaging, version,
        files: [...new Set(['pom', packaging])].map(extension => ({
          name: `${artifactId}-${version}.${extension}`, sha256: 'a'.repeat(64)
        }))};
    })
  });
  connector.provenance.build.repository = connector.repository;
  connector.provenance.publication.repository = connector.repository;
  assert.equal(validateCandidateManifest(connector, config).mavenArtifacts.length, 43);
  const historical = structuredClone(connector);
  historical.mavenArtifacts = historical.mavenArtifacts.filter(a => a.artifactId !== 'conversation-context-connector');
  assert.throws(() => validateCandidateManifest(historical, config), /omits coordinates required.*conversation-context-connector/);
  assert.equal(validateCandidateManifest(historical, config, {requireAllOwnedCoordinates: false}).mavenArtifacts.length, 42);
  const foreign = structuredClone(connector);
  foreign.mavenArtifacts.find(a => a.artifactId === 'conversation-context-connector').artifactId = 'unregistered-connector';
  for (const requireAllOwnedCoordinates of [true, false]) {
    assert.throws(() => validateCandidateManifest(foreign, config, {requireAllOwnedCoordinates}), /not owned/);
  }
  const priorCatalog = structuredClone(config);
  priorCatalog.components.connectors.allowedCoordinates = priorCatalog.components.connectors.allowedCoordinates.filter(c => c !== coordinate);
  assert.throws(() => validateCandidateManifest(connector, priorCatalog), /not owned/);
});

test('current candidates are complete while historical baseline manifests retain strict ownership', () => {
  const historical = manifest();
  historical.mavenArtifacts = historical.mavenArtifacts.slice(1);
  assert.throws(
    () => validateCandidateManifest(historical, config),
    /pipelineframework-blocks.*current component contract/
  );
  assert.equal(
    validateCandidateManifest(historical, config, {requireAllOwnedCoordinates: false}).component,
    'blocks'
  );

  const foreign = structuredClone(historical);
  foreign.mavenArtifacts[0].groupId = 'com.example';
  assert.throws(
    () => validateCandidateManifest(foreign, config, {requireAllOwnedCoordinates: false}),
    /not owned/
  );
});

test('materialization permits missing coordinates only for named Maven components', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-historical-manifest-'));
  const manifestPath = join(directory, 'candidate-manifest.json');
  const outputPath = join(directory, 'materialization-plan.json');
  const historical = manifest();
  historical.mavenArtifacts = historical.mavenArtifacts.slice(1);
  await writeFile(manifestPath, `${JSON.stringify(historical)}\n`);

  const script = new URL('../scripts/materialization-plan.mjs', import.meta.url);
  const components = new URL('../components.yml', import.meta.url);
  const args = [
    script.pathname,
    '--components', components.pathname,
    '--manifests', manifestPath,
    '--output', outputPath
  ];
  await assert.rejects(execFileAsync(process.execPath, args), /omits coordinates required/);
  await assert.rejects(
    execFileAsync(process.execPath, [...args, '--allowMissingCoordinatesFor', 'runtime']),
    /omits coordinates required/
  );
  for (const component of ['examples', 'unknown']) {
    await assert.rejects(
      execFileAsync(process.execPath, [...args, '--allowMissingCoordinatesFor', component]),
      /cannot allow missing coordinates/
    );
  }
  await execFileAsync(process.execPath, [...args, '--allowMissingCoordinatesFor', 'blocks']);
  const plan = JSON.parse(await readFile(outputPath, 'utf8'));
  assert.equal(plan.artifacts.length, historical.mavenArtifacts.length);

  historical.mavenArtifacts[0].groupId = 'com.example';
  await writeFile(manifestPath, `${JSON.stringify(historical)}\n`);
  await assert.rejects(
    execFileAsync(process.execPath, [...args, '--allowMissingCoordinatesFor', 'blocks']),
    /cannot materialize manifest .*\(blocks, The-Pipeline-Framework\/pipelineframework-blocks, 26\.9\.4-pr\.42\.abcdef123456\).*not owned/
  );
});

test('source-only candidate manifests carry identity and provenance without Maven artifacts', () => {
  const sourceManifest = manifest({
    repository: config.components.examples.repository,
    component: 'examples',
    mavenArtifacts: []
  });
  sourceManifest.provenance.build.repository = sourceManifest.repository;
  sourceManifest.provenance.publication.repository = sourceManifest.repository;
  assert.equal(validateCandidateManifest(sourceManifest, config).component, 'examples');
  sourceManifest.mavenArtifacts = manifest().mavenArtifacts;
  assert.throws(() => validateCandidateManifest(sourceManifest, config), /source-only candidate manifest/);
});

test('raw manifest checksum and dispatch values must agree', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-contracts-'));
  const path = join(directory, 'candidate.json');
  await writeFile(path, `${JSON.stringify(manifest(), null, 2)}\n`);
  const checksum = await sha256File(path);
  const matching = event({manifest_sha256: checksum});
  validateEventAgainstManifest(matching, manifest(), checksum);
  assert.throws(() => validateEventAgainstManifest(event(), manifest(), checksum), /checksum/);
});

test('GitHub provenance binds the trusted build and publisher runs', () => {
  const sourceRepository = {full_name: event().source_repository, default_branch: 'main'};
  const publicationRun = {
    id: 123,
    run_attempt: 1,
    status: 'completed',
    conclusion: 'success',
    path: '.github/workflows/tpf-candidate-publish.yml',
    event: 'workflow_run',
    head_branch: 'main',
    repository: {full_name: event().source_repository}
  };
  const buildRun = {
    id: 122,
    run_attempt: 1,
    status: 'completed',
    conclusion: 'success',
    path: '.github/workflows/tpf-candidate-build.yml',
    event: 'pull_request',
    repository: {full_name: event().source_repository},
    pull_requests: [{number: 42, head: {sha}}]
  };
  const pullRequest = {
    number: 42,
    base: {repo: {full_name: event().source_repository}},
    head: {sha, repo: {full_name: 'contributor/pipelineframework-blocks'}}
  };
  validateGitHubProvenance(event(), manifest(), sourceRepository, publicationRun, buildRun, pullRequest);
  assert.throws(() => validateGitHubProvenance(event(), manifest(), sourceRepository, publicationRun, buildRun, {...pullRequest, head: {...pullRequest.head, sha: otherSha}}), /stale/);
  assert.throws(() => validateGitHubProvenance(event(), manifest(), sourceRepository, {...publicationRun, path: '.github/workflows/other.yml'}, buildRun, pullRequest), /workflow path/);
  assert.throws(() => validateGitHubProvenance(event(), manifest(), sourceRepository, publicationRun, {...buildRun, pull_requests: []}, pullRequest), /not associated/);
});

test('main provenance binds the candidate SHA to the default-branch build, not the publisher SHA', () => {
  const candidateManifest = manifest({
    pullRequestNumber: null,
    candidateVersion: '26.9.4-main.abcdef123456'
  });
  candidateManifest.provenance.build.event = 'push';
  const candidateEvent = event({
    pull_request_number: null,
    candidate_version: '26.9.4-main.abcdef123456'
  });
  const sourceRepository = {full_name: candidateEvent.source_repository, default_branch: 'main'};
  const publicationRun = {
    id: 123,
    run_attempt: 1,
    head_sha: otherSha,
    head_branch: 'main',
    status: 'completed',
    conclusion: 'success',
    path: '.github/workflows/tpf-candidate-publish.yml',
    event: 'workflow_run',
    repository: {full_name: candidateEvent.source_repository}
  };
  const buildRun = {
    id: 122,
    run_attempt: 1,
    head_sha: sha,
    head_branch: 'main',
    status: 'completed',
    conclusion: 'success',
    path: '.github/workflows/tpf-candidate-build.yml',
    event: 'push',
    repository: {full_name: candidateEvent.source_repository}
  };
  validateGitHubProvenance(candidateEvent, candidateManifest, sourceRepository, publicationRun, buildRun, null);
  assert.throws(
    () => validateGitHubProvenance(candidateEvent, candidateManifest, sourceRepository, publicationRun, {...buildRun, head_sha: otherSha}, null),
    /build head SHA/
  );
  assert.throws(
    () => validateGitHubProvenance(candidateEvent, candidateManifest, {...sourceRepository, default_branch: 'trunk'}, publicationRun, buildRun, null),
    /publisher did not run/
  );
});

test('baseline forbids floating Maven versions and container tags', () => {
  assert.equal(validateBaseline(baseline(), config).revision, 7);
  const floating = baseline();
  floating.components.runtime.mavenVersion = '26.10.1-SNAPSHOT';
  assert.throws(() => validateBaseline(floating, config), /floating/);
  const taggedImage = baseline();
  taggedImage.images['ghcr.io/the-pipeline-framework/csv'] = 'latest';
  assert.throws(() => validateBaseline(taggedImage, config), /immutable sha256 digest/);
});

test('candidate overlays are deterministic and component-unique', () => {
  const first = overlayBaseline(baseline(), digest, [manifest()], ['c'.repeat(64)], config);
  const second = overlayBaseline(baseline(), digest, [manifest()], ['c'.repeat(64)], config);
  assert.equal(canonicalJson(first), canonicalJson(second));
  assert.equal(first.components.blocks.mavenVersion, manifest().candidateVersion);
  const hinted = overlayBaseline(baseline(), digest, [manifest({suiteHints: ['coordination-compatibility']})], ['c'.repeat(64)], config);
  assert.deepEqual(hinted.candidates[0].suiteHints, ['coordination-compatibility']);
  assert.throws(() => validateCandidateManifest(manifest({suiteHints: ['examples-verify', 'examples-verify']}), config), /contains duplicates/);
  assert.throws(() => overlayBaseline(baseline(), digest, [manifest(), manifest()], ['c'.repeat(64), 'd'.repeat(64)], config), /more than one blocks/);
});

test('publisher hints may widen but cannot reduce central coverage', () => {
  const base = selectSuites('blocks', policy);
  const widened = selectSuites('blocks', policy, [], ['coordination-compatibility']);
  assert.deepEqual(base, ['examples-verify', 'expansions-resolution', 'rag-system', 'references-core']);
  assert.deepEqual(widened, ['coordination-compatibility', ...base]);
});

test('non-semantic path rules suppress product tests while mixed changes fall back to full coverage', () => {
  assert.deepEqual(selectSuites('runtime', policy, ['README.md', 'docs/architecture/runtime.md']), []);
  assert.deepEqual(selectSuites('runtime', policy, ['.github/ISSUE_TEMPLATE/bug.yml', '.github/CODEOWNERS']), []);
  assert.deepEqual(selectSuites('runtime', policy, ['.github/README.md', '.github/PULL_REQUEST_TEMPLATE/change.md']), []);
  assert.deepEqual(selectSuites('runtime', policy, ['.github/workflows/build.yml']), policy.componentPolicy.runtime.required.slice().sort());
  assert.deepEqual(selectSuites('runtime', policy, ['.github/actions/candidate/action.yml']), policy.componentPolicy.runtime.required.slice().sort());
  assert.deepEqual(selectSuites('runtime', policy, ['.github/tpf-system-tests.json']), policy.componentPolicy.runtime.required.slice().sort());
  assert.deepEqual(
    selectSuites('runtime', policy, ['README.md', 'runtime/src/main/java/Runtime.java']),
    policy.componentPolicy.runtime.required.slice().sort()
  );
  assert.deepEqual(selectPostMergeSuites('runtime', policy), ['csv-ha']);
});

test('runtime and CSV changes require observability evidence pinned to the application source', () => {
  for (const component of ['runtime', 'csvPayments']) {
    assert.ok(selectSuites(component, policy).includes('csv-observability'));
  }
  assert.ok(policy.fullTrain.includes('csv-observability'));
  const resolved = overlayBaseline(baseline(), digest, [manifest()], ['c'.repeat(64)], config);
  const [suite] = suiteMatrix(['csv-observability'], policy, resolved, config);
  assert.equal(suite.repository, config.components.csvPayments.repository);
  assert.equal(suite.sha, resolved.testHarnesses.csvPayments.sha);
  assert.equal(suite.entrypoint, 'observability');
});

test('suite matrix pins owner source SHAs from the resolved set', () => {
  const resolved = overlayBaseline(baseline(), digest, [manifest()], ['c'.repeat(64)], config);
  const [suite] = suiteMatrix(['expansions-resolution'], policy, resolved, config);
  assert.equal(suite.repository, config.components.expansions.repository);
  assert.equal(suite.sha, resolved.components.expansions.sha);
  assert.equal(suite.checkout, undefined);
  assert.deepEqual(suite.versionProperties, config.components.expansions.consumerVersionProperties);

  const checkout = {
    mode: 'merge',
    baseRef: 'main',
    baseSha: 'e'.repeat(40),
    pullRequestNumber: 165,
    testedSha: 'f'.repeat(40)
  };
  resolved.candidates.push({
    component: 'runtime',
    repository: config.components.runtime.repository,
    sha: resolved.components.runtime.sha,
    candidateVersion: '26.12.3-pr.165.111111111111',
    manifestDigest: digest,
    suiteHints: [],
    checkout
  });
  const [runtimeSuite] = suiteMatrix(['runtime-deployment'], policy, resolved, config);
  assert.deepEqual(runtimeSuite.checkout, checkout);
});

test('product matrix groups suites into a bounded set of coarse shards', () => {
  const resolved = overlayBaseline(baseline(), digest, [manifest()], ['c'.repeat(64)], config);
  const selected = selectSuites('blocks', policy);
  const shards = shardMatrix(selected, policy, resolved, config);
  assert.deepEqual(shards.map(({shard}) => shard), ['applications', 'ecosystem', 'examples', 'references']);
  assert.deepEqual(shards.flatMap(({suites}) => suites.map(({suite}) => suite)).sort(), selected);
  assert.ok(shards.every(({suites}) => suites.length > 0));
});

test('promotion increments the baseline and rejects a stale tested revision', () => {
  const current = baseline();
  const resolved = overlayBaseline(current, digest, [manifest()], ['c'.repeat(64)], config);
  const promoted = nextBaseline(current, resolved, '2026-09-23T01:00:00.000Z');
  assert.equal(promoted.revision, 8);
  assert.equal(promoted.components.blocks.mavenVersion, manifest().candidateVersion);
  assert.throws(() => nextBaseline({...current, revision: 8}, resolved, '2026-09-23T01:00:00.000Z'), /not tested against/);
});

test('nightly reconciliation overlays only current, changed main candidates', () => {
  const current = baseline();
  const candidate = mainManifest();
  const resolved = reconcileMainCandidates(current, digest, [candidate], [`sha256:${'c'.repeat(64)}`], {blocks: sha}, config);
  assert.equal(resolved.candidates.length, 1);
  assert.equal(resolved.components.blocks.sha, sha);
  assert.equal(resolved.components.blocks.mavenVersion, candidate.candidateVersion);

  const stale = reconcileMainCandidates(current, digest, [candidate], [`sha256:${'c'.repeat(64)}`], {blocks: otherSha}, config);
  assert.deepEqual(stale.candidates, []);
  assert.deepEqual(stale.components, current.components);

  current.components.blocks = {
    repository: candidate.repository,
    sha: candidate.sourceSha,
    mavenVersion: candidate.candidateVersion,
    manifestDigest: `sha256:${'c'.repeat(64)}`
  };
  const unchanged = reconcileMainCandidates(current, digest, [candidate], [`sha256:${'c'.repeat(64)}`], {blocks: sha}, config);
  assert.deepEqual(unchanged.candidates, []);

  const baseRuntimeMain = mainManifest();
  const historicalRuntime = {
    ...baseRuntimeMain,
    component: 'runtime',
    repository: config.components.runtime.repository,
    provenance: {
      build: {...baseRuntimeMain.provenance.build, repository: config.components.runtime.repository},
      publication: {...baseRuntimeMain.provenance.publication, repository: config.components.runtime.repository}
    },
    mavenArtifacts: config.components.runtime.allowedCoordinates
      .filter((coordinate) => !coordinate.includes('pipelineframework-runtime-aws') && !coordinate.includes('pipelineframework-runtime-kafka'))
      .map((coordinate) => {
        const [groupId, artifactId, packaging] = coordinate.split(':');
        const ext = packaging === 'maven-plugin' ? 'jar' : packaging;
        const primary = `${artifactId}-26.9.4-main.${sha.slice(0, 12)}.${ext}`;
        const pom = `${artifactId}-26.9.4-main.${sha.slice(0, 12)}.pom`;
        const files = primary === pom
          ? [{name: pom, sha256: '1'.repeat(64)}]
          : [{name: primary, sha256: '1'.repeat(64)}, {name: pom, sha256: '2'.repeat(64)}];
        return {groupId, artifactId, version: `26.9.4-main.${sha.slice(0, 12)}`, packaging, files};
      })
  };
  const runtimeDigest = `sha256:${'d'.repeat(64)}`;
  current.components.runtime = {
    repository: historicalRuntime.repository,
    sha: historicalRuntime.sourceSha,
    mavenVersion: historicalRuntime.candidateVersion,
    manifestDigest: runtimeDigest
  };
  const pinnedHistorical = reconcileMainCandidates(current, digest, [historicalRuntime], [runtimeDigest], {runtime: sha}, config);
  assert.deepEqual(pinnedHistorical.candidates, []);
  assert.throws(
    () => reconcileMainCandidates(current, digest, [historicalRuntime], [`sha256:${'e'.repeat(64)}`], {runtime: sha}, config),
    /omits coordinates required/
  );
  const newIncompleteRuntime = {
    ...historicalRuntime,
    sourceSha: otherSha,
    candidateVersion: `26.9.4-main.${otherSha.slice(0, 12)}`,
    mavenArtifacts: historicalRuntime.mavenArtifacts.map((artifact) => ({
      ...artifact,
      version: `26.9.4-main.${otherSha.slice(0, 12)}`,
      files: artifact.files.map((file) => ({
        ...file,
        name: file.name.replace(sha.slice(0, 12), otherSha.slice(0, 12))
      }))
    }))
  };
  assert.throws(
    () => reconcileMainCandidates(current, digest, [newIncompleteRuntime], [`sha256:${'e'.repeat(64)}`], {runtime: otherSha}, config),
    /omits coordinates required/
  );
});

test('nightly reconciliation rejects pull-request candidates and stale promotion heads', () => {
  assert.throws(
    () => reconcileMainCandidates(baseline(), digest, [manifest()], [`sha256:${'c'.repeat(64)}`], {blocks: sha}, config),
    /must not belong to a pull request/
  );
  const resolved = reconcileMainCandidates(baseline(), digest, [mainManifest()], [`sha256:${'c'.repeat(64)}`], {blocks: sha}, config);
  assert.throws(
    () => validateResolvedCandidateHeads(resolved, {blocks: otherSha}, config),
    /no longer the default-branch head/
  );
  assert.equal(validateResolvedCandidateHeads(resolved, {blocks: sha}, config), resolved);
});

test('checked-in schemas are valid JSON and do not allow candidate-event extras', async () => {
  const schema = JSON.parse(await readFile(new URL('schemas/candidate-event.schema.json', root), 'utf8'));
  assert.equal(schema.additionalProperties, false);
  assert.equal(schema.required.length, 9);
  const candidateSchema = JSON.parse(await readFile(new URL('schemas/candidate-manifest.schema.json', root), 'utf8'));
  assert.equal(candidateSchema.additionalProperties, false);
  assert.deepEqual(candidateSchema.properties.provenance.required, ['build', 'publication']);
  assert.equal(candidateSchema.$defs.workflowRun.additionalProperties, false);
  const compatibilityCandidateSchema = JSON.parse(await readFile(new URL('schemas/compatibility-candidate-manifest.schema.json', root), 'utf8'));
  assert.equal(compatibilityCandidateSchema.additionalProperties, false);
  assert.equal(compatibilityCandidateSchema.properties.provenance.additionalProperties, false);
  assert.equal(compatibilityCandidateSchema.properties.provenance.properties.workflowPath.const, '.github/workflows/system-test-compatibility-set.yml');
  const compatibilitySetSchema = JSON.parse(await readFile(new URL('schemas/compatibility-set.schema.json', root), 'utf8'));
  assert.equal(compatibilitySetSchema.additionalProperties, false);
  assert.equal(compatibilitySetSchema.properties.requests.minItems, 1);
  assert.deepEqual(compatibilitySetSchema.allOf[0].then.required, ['stackSnapshot', 'stackRevision']);
  assert.equal(compatibilitySetSchema.properties.requests.items.additionalProperties, false);
  const baselineSchema = JSON.parse(await readFile(new URL('schemas/baseline-manifest.schema.json', root), 'utf8'));
  assert.equal(baselineSchema.properties.components.additionalProperties, false);
  assert.equal(baselineSchema.properties.testHarnesses.additionalProperties, false);
  assert.equal(baselineSchema.$defs.mavenComponent.additionalProperties, false);
});

test('compatibility-set PR URLs resolve to unique allowed components', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-compatibility-set-'));
  const input = join(directory, 'pull-requests.txt');
  const output = join(directory, 'request.json');
  await writeFile(input, [
    'https://github.com/The-Pipeline-Framework/pipelineframework/pull/968',
    'https://github.com/The-Pipeline-Framework/pipelineframework-runtime/pull/12',
    'https://github.com/The-Pipeline-Framework/pipelineframework-blocks/pull/34'
  ].join('\n'));
  await execFileAsync(process.execPath, [
    new URL('../scripts/parse-compatibility-prs.mjs', import.meta.url).pathname,
    '--components', new URL('../components.yml', import.meta.url).pathname,
    '--input', input,
    '--setId', 'manual-123',
    '--output', output
  ]);
  const parsed = JSON.parse(await readFile(output, 'utf8'));
  assert.deepEqual(parsed.requests.map(({component}) => component), ['blocks', 'runtime']);

  await writeFile(input, [
    'https://github.com/The-Pipeline-Framework/pipelineframework-runtime/pull/12',
    'https://github.com/The-Pipeline-Framework/pipelineframework-runtime/pull/13'
  ].join('\n'));
  await assert.rejects(
    execFileAsync(process.execPath, [
      new URL('../scripts/parse-compatibility-prs.mjs', import.meta.url).pathname,
      '--components', new URL('../components.yml', import.meta.url).pathname,
      '--input', input,
      '--setId', 'manual-123',
      '--output', output
    ]),
    /multiple pull requests/
  );
});

test('candidate event CLI emits the workflow output names', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-event-output-'));
  const eventPath = join(directory, 'event.json');
  await writeFile(eventPath, `${JSON.stringify(event())}\n`);
  const {stdout} = await execFileAsync(process.execPath, [
    new URL('../scripts/validate-event.mjs', import.meta.url).pathname,
    '--components', new URL('../components.yml', import.meta.url).pathname,
    '--event', eventPath
  ]);
  const summary = JSON.parse(stdout);
  assert.deepEqual(Object.keys(summary).sort(), [
    'candidate_version', 'compatibility_set_id', 'component', 'publication_run_id',
    'pull_request_number', 'repository', 'repository_name', 'source_sha'
  ]);
});
