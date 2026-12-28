import assert from 'node:assert/strict';
import {mkdtemp, mkdir, readFile, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {spawnSync} from 'node:child_process';
import test from 'node:test';
import {checkoutCompatibilitySource} from '../scripts/lib/git-checkout.mjs';

const runner = new URL('../scripts/run-shard.mjs', import.meta.url).pathname;
const preparer = new URL('../scripts/prepare-shard-sources.mjs', import.meta.url).pathname;

test('product shard runs owner suites sequentially against one resolved set and Maven repository', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-run-shard-'));
  const coordination = join(directory, 'coordination');
  const owners = join(directory, 'owners');
  const owner = join(owners, 'examples');
  const capture = join(directory, 'capture.txt');
  await mkdir(join(coordination, '.github'), {recursive: true});
  await mkdir(owner, {recursive: true});
  const command = (label) => ['bash', '-c', `printf '${label}:%s\\n' "$MAVEN_ARGS" >> "$TPF_CAPTURE"`];
  await writeFile(join(coordination, '.github', 'tpf-system-tests.json'), JSON.stringify({
    schemaVersion: 1,
    suites: {compatibility: {command: command('coordination'), timeoutMinutes: 1}}
  }));
  await writeFile(join(owner, 'suite.json'), JSON.stringify({
    schemaVersion: 1,
    suites: {verify: {command: command('examples'), timeoutMinutes: 1}}
  }));
  await writeFile(join(directory, 'resolved.json'), JSON.stringify({components: {}, coordinationBom: {mavenVersion: '26.9.4-system-test.1234567890ab'}}));
  await writeFile(join(directory, 'shard.json'), JSON.stringify({
    shard: 'consumers',
    suites: [
      {suite: 'coordination-compatibility', owner: 'coordination', manifest: null, entrypoint: 'compatibility', versionProperties: {}},
      {suite: 'examples-verify', owner: 'examples', manifest: 'suite.json', entrypoint: 'verify', versionProperties: {}}
    ]
  }));

  const result = spawnSync(process.execPath, [runner,
    '--shard', join(directory, 'shard.json'),
    '--coordination', coordination,
    '--owners', owners,
    '--resolvedSet', join(directory, 'resolved.json'),
    '--mavenRepository', join(directory, 'm2')
  ], {env: {...process.env, TPF_JAVA_21_HOME: directory, TPF_JAVA_25_HOME: directory, TPF_CAPTURE: capture}, encoding: 'utf8'});

  assert.equal(result.status, 0, result.stderr);
  const captured = await readFile(capture, 'utf8');
  assert.deepEqual(captured.trim().split('\n').map((line) => line.split(':', 1)[0]), ['coordination', 'examples']);
});

test('shard source preparation rejects conflicting immutable pins before checkout', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-prepare-shard-'));
  const shard = join(directory, 'shard.json');
  await writeFile(shard, JSON.stringify({suites: [
    {owner: 'examples', repository: 'The-Pipeline-Framework/pipelineframework-examples', sha: 'a'.repeat(40)},
    {owner: 'examples', repository: 'The-Pipeline-Framework/pipelineframework-examples', sha: 'b'.repeat(40)}
  ]}));
  const result = spawnSync(process.execPath, [preparer, '--shard', shard, '--output', join(directory, 'owners')], {encoding: 'utf8'});
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /conflicting pins/);
});

test('product shard runs remaining suites after one suite fails', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-run-shard-failure-'));
  const coordination = join(directory, 'coordination');
  const owner = join(directory, 'owners', 'examples');
  const capture = join(directory, 'capture.txt');
  await mkdir(coordination, {recursive: true});
  await mkdir(owner, {recursive: true});
  await writeFile(join(owner, 'suite.json'), JSON.stringify({schemaVersion: 1, suites: {
    fail: {command: ['bash', '-c', 'exit 7'], timeoutMinutes: 1},
    after: {command: ['bash', '-c', 'printf after > "$TPF_CAPTURE"'], timeoutMinutes: 1}
  }}));
  await writeFile(join(directory, 'resolved.json'), JSON.stringify({components: {}}));
  await writeFile(join(directory, 'shard.json'), JSON.stringify({suites: [
    {suite: 'first', owner: 'examples', manifest: 'suite.json', entrypoint: 'fail', versionProperties: {}},
    {suite: 'second', owner: 'examples', manifest: 'suite.json', entrypoint: 'after', versionProperties: {}}
  ]}));

  const result = spawnSync(process.execPath, [runner,
    '--shard', join(directory, 'shard.json'),
    '--coordination', coordination,
    '--owners', join(directory, 'owners'),
    '--resolvedSet', join(directory, 'resolved.json'),
    '--mavenRepository', join(directory, 'm2')
  ], {env: {...process.env, TPF_JAVA_21_HOME: directory, TPF_JAVA_25_HOME: directory, TPF_CAPTURE: capture}, encoding: 'utf8'});

  assert.notEqual(result.status, 0);
  assert.equal(await readFile(capture, 'utf8'), 'after');
  assert.match(result.stderr, /product shard failed: first/);
});

test('mixed shard selects the registered JDK per owner without leaking CLI Java 25', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-shard-jdks-'));
  const owners = join(directory, 'owners');
  const capture = join(directory, 'capture.txt');
  const java21 = join(directory, 'jdk21');
  const java25 = join(directory, 'jdk25');
  for (const [home, version] of [[java21, 21], [java25, 25]]) {
    await mkdir(join(home, 'bin'), {recursive: true});
    await writeFile(join(home, 'bin', 'java'), `#!/bin/sh\nprintf '${version}\\n'\n`, {mode: 0o755});
  }
  for (const owner of ['cli', 'runtime', 'examples']) {
    await mkdir(join(owners, owner), {recursive: true});
    await writeFile(join(owners, owner, 'suite.json'), JSON.stringify({schemaVersion: 1, suites: {
      verify: {command: ['bash', '-c', 'printf "%s:" "$JAVA_HOME" >> "$TPF_CAPTURE"; java >> "$TPF_CAPTURE"'], timeoutMinutes: 1}
    }}));
  }
  await writeFile(join(directory, 'resolved.json'), JSON.stringify({components: {}}));
  await writeFile(join(directory, 'shard.json'), JSON.stringify({suites: ['cli', 'runtime', 'examples'].map((owner) => ({
    suite: `${owner}-verify`, owner, manifest: 'suite.json', entrypoint: 'verify', versionProperties: {}
  }))}));
  const result = spawnSync(process.execPath, [runner,
    '--shard', join(directory, 'shard.json'), '--coordination', directory,
    '--owners', owners, '--resolvedSet', join(directory, 'resolved.json'),
    '--mavenRepository', join(directory, 'm2')
  ], {env: {...process.env, JAVA_HOME: java21, TPF_JAVA_21_HOME: java21,
    TPF_JAVA_25_HOME: java25, TPF_CAPTURE: capture}, encoding: 'utf8'});
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual((await readFile(capture, 'utf8')).trim().split('\n'), [
    `${java25}:25`, `${java21}:21`, `${java25}:25`
  ]);
});

for (const [owner, version] of [['runtime', 21], ['cli', 25], ['examples', 25]]) {
  test(`${owner} verification refuses an absent Java ${version} home despite inherited Java 25`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'tpf-shard-missing-jdk-'));
    const ownerDirectory = join(directory, 'owners', owner);
    const capture = join(directory, 'capture.txt');
    await mkdir(ownerDirectory, {recursive: true});
    await writeFile(join(ownerDirectory, 'suite.json'), JSON.stringify({schemaVersion: 1, suites: {
      verify: {command: ['bash', '-c', 'printf ran > "$TPF_CAPTURE"'], timeoutMinutes: 1}
    }}));
    await writeFile(join(directory, 'resolved.json'), JSON.stringify({components: {}}));
    await writeFile(join(directory, 'shard.json'), JSON.stringify({suites: [
      {suite: `${owner}-verify`, owner, manifest: 'suite.json', entrypoint: 'verify', versionProperties: {}}
    ]}));
    const environment = {...process.env, JAVA_HOME: join(directory, 'jdk25'), TPF_CAPTURE: capture};
    delete environment[`TPF_JAVA_${version}_HOME`];
    const result = spawnSync(process.execPath, [runner,
      '--shard', join(directory, 'shard.json'), '--coordination', directory,
      '--owners', join(directory, 'owners'), '--resolvedSet', join(directory, 'resolved.json'),
      '--mavenRepository', join(directory, 'm2')
    ], {env: environment, encoding: 'utf8'});
    assert.notEqual(result.status, 0);
    assert.ok(result.stderr.includes(`JDK ${version} is required for ${owner}; TPF_JAVA_${version}_HOME is missing`), result.stderr);
    await assert.rejects(readFile(capture), {code: 'ENOENT'});
  });
}

function git(cwd, args, env = process.env) {
  const result = spawnSync('git', ['-C', cwd, ...args], {encoding: 'utf8', env});
  assert.equal(result.status, 0, `git ${args.join(' ')} failed:\n${result.stderr}`);
  return result.stdout.trim();
}

async function createDivergedPullRequestRemote(directory, repository, pullRequestNumber, allowAnySha = true) {
  const remoteRoot = join(directory, 'remotes');
  const bare = join(remoteRoot, `${repository}.git`);
  const seed = join(directory, 'seed');
  await mkdir(bare, {recursive: true});
  await mkdir(seed, {recursive: true});
  git(bare, ['init', '--quiet', '--bare', '--initial-branch=main']);
  if (allowAnySha) git(bare, ['config', 'uploadpack.allowAnySHA1InWant', 'true']);

  const commitEnv = {
    ...process.env,
    GIT_AUTHOR_NAME: 'Test Author',
    GIT_AUTHOR_EMAIL: 'test@example.com',
    GIT_COMMITTER_NAME: 'Test Author',
    GIT_COMMITTER_EMAIL: 'test@example.com'
  };
  git(seed, ['init', '--quiet', '--initial-branch=main']);
  git(seed, ['remote', 'add', 'origin', bare]);
  await writeFile(join(seed, 'base.txt'), 'initial\n');
  git(seed, ['add', 'base.txt']);
  git(seed, ['commit', '--quiet', '-m', 'initial'], commitEnv);
  git(seed, ['checkout', '--quiet', '-b', 'feat/pr']);
  await writeFile(join(seed, 'pr.txt'), 'from-pr\n');
  git(seed, ['add', 'pr.txt']);
  git(seed, ['commit', '--quiet', '-m', 'pr change'], commitEnv);
  const sourceSha = git(seed, ['rev-parse', 'HEAD']);
  git(seed, ['push', '--quiet', 'origin', `HEAD:refs/pull/${pullRequestNumber}/head`]);

  git(seed, ['checkout', '--quiet', 'main']);
  await writeFile(join(seed, 'main-only.txt'), 'from-main-after-branch-cut\n');
  git(seed, ['add', 'main-only.txt']);
  git(seed, ['commit', '--quiet', '-m', 'main advances'], commitEnv);
  const baseSha = git(seed, ['rev-parse', 'HEAD']);
  git(seed, ['push', '--quiet', 'origin', 'main']);

  return {remoteRoot, bare, seed, commitEnv, baseSha, sourceSha};
}

test('shard source preparation reproduces the exact base+PR merge commit from bootstrap even if the PR ref advances', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-shard-merge-'));
  const repository = 'The-Pipeline-Framework/pipelineframework-runtime';
  const {remoteRoot, bare, seed, commitEnv, baseSha, sourceSha} = await createDivergedPullRequestRemote(directory, repository, 165, true);

  const testedSha = await checkoutCompatibilitySource({
    destination: join(directory, 'bootstrap-runtime'),
    remoteUrl: bare,
    component: 'runtime',
    sourceSha,
    baseRef: 'main',
    baseSha,
    pullRequestNumber: 165,
    merged: false,
    strictPrHead: true
  });

  // Advance refs/pull/165/head after bootstrap; shard preparation must still reproduce exact pinned sourceSha.
  git(seed, ['checkout', '--quiet', 'feat/pr']);
  await writeFile(join(seed, 'moved-pr.txt'), 'should-not-appear\n');
  git(seed, ['add', 'moved-pr.txt']);
  git(seed, ['commit', '--quiet', '-m', 'pr moved after bootstrap'], commitEnv);
  git(seed, ['push', '--quiet', '--force', 'origin', 'HEAD:refs/pull/165/head']);

  const gitConfig = join(directory, 'gitconfig');
  await writeFile(gitConfig, `[url "file://${remoteRoot}/"]\n\tinsteadOf = https://github.com/\n`);
  const shard = join(directory, 'shard.json');
  await writeFile(shard, JSON.stringify({suites: [{
    owner: 'runtime',
    repository,
    sha: sourceSha,
    checkout: {mode: 'merge', baseRef: 'main', baseSha, pullRequestNumber: 165, testedSha}
  }]}));

  const owners = join(directory, 'owners');
  const result = spawnSync(process.execPath, [preparer, '--shard', shard, '--output', owners], {
    env: {...process.env, GIT_CONFIG_GLOBAL: gitConfig},
    encoding: 'utf8'
  });
  assert.equal(result.status, 0, result.stderr);
  const runtimeDir = join(owners, 'runtime');
  assert.equal(git(runtimeDir, ['rev-parse', 'HEAD']), testedSha);
  assert.equal(await readFile(join(runtimeDir, 'main-only.txt'), 'utf8'), 'from-main-after-branch-cut\n');
  assert.equal(await readFile(join(runtimeDir, 'pr.txt'), 'utf8'), 'from-pr\n');
  await assert.rejects(readFile(join(runtimeDir, 'moved-pr.txt')), {code: 'ENOENT'});

  // Tampering with testedSha must fail verification.
  const tamperedShard = join(directory, 'tampered-shard.json');
  await writeFile(tamperedShard, JSON.stringify({suites: [{
    owner: 'runtime',
    repository,
    sha: sourceSha,
    checkout: {mode: 'merge', baseRef: 'main', baseSha, pullRequestNumber: 165, testedSha: '0'.repeat(40)}
  }]}));
  const tampered = spawnSync(process.execPath, [preparer, '--shard', tamperedShard, '--output', join(directory, 'owners-tampered')], {
    env: {...process.env, GIT_CONFIG_GLOBAL: gitConfig},
    encoding: 'utf8'
  });
  assert.notEqual(tampered.status, 0);
  assert.match(tampered.stderr, /expected 0000000000000000000000000000000000000000/);
});

test('shard source preparation checks out merged commit mode and rejects conflicting checkout pins', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tpf-shard-commit-mode-'));
  const repository = 'The-Pipeline-Framework/pipelineframework-examples';
  const {remoteRoot, seed, commitEnv, sourceSha} = await createDivergedPullRequestRemote(directory, repository, 77, false);

  git(seed, ['checkout', '--quiet', 'main']);
  git(seed, ['merge', '--quiet', '--no-ff', sourceSha, '-m', 'merge pr 77'], commitEnv);
  const mergeCommitSha = git(seed, ['rev-parse', 'HEAD']);
  git(seed, ['push', '--quiet', 'origin', 'main']);

  const gitConfig = join(directory, 'gitconfig');
  await writeFile(gitConfig, `[url "file://${remoteRoot}/"]\n\tinsteadOf = https://github.com/\n`);
  const shard = join(directory, 'shard.json');
  await writeFile(shard, JSON.stringify({suites: [{
    owner: 'examples',
    repository,
    sha: sourceSha,
    checkout: {mode: 'commit', baseRef: 'main', testedSha: mergeCommitSha}
  }]}));

  const owners = join(directory, 'owners');
  const result = spawnSync(process.execPath, [preparer, '--shard', shard, '--output', owners], {
    env: {...process.env, GIT_CONFIG_GLOBAL: gitConfig},
    encoding: 'utf8'
  });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(git(join(owners, 'examples'), ['rev-parse', 'HEAD']), mergeCommitSha);

  const conflictingShard = join(directory, 'conflict-shard.json');
  await writeFile(conflictingShard, JSON.stringify({suites: [
    {owner: 'examples', repository, sha: sourceSha, checkout: {mode: 'commit', baseRef: 'main', testedSha: mergeCommitSha}},
    {owner: 'examples', repository, sha: sourceSha}
  ]}));
  const conflict = spawnSync(process.execPath, [preparer, '--shard', conflictingShard, '--output', join(directory, 'owners-conflict')], {
    encoding: 'utf8'
  });
  assert.notEqual(conflict.status, 0);
  assert.match(conflict.stderr, /conflicting pins/);
});
