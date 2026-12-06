import {mkdir} from 'node:fs/promises';
import {spawn} from 'node:child_process';

const SHA_PATTERN = /^[0-9a-f]{40}$/;
const DETERMINISTIC_GIT_ENV = Object.freeze({
  GIT_AUTHOR_NAME: 'TPF System Tests',
  GIT_AUTHOR_EMAIL: 'system-tests@pipelineframework.org',
  GIT_AUTHOR_DATE: '2000-01-01T00:00:00Z',
  GIT_COMMITTER_NAME: 'TPF System Tests',
  GIT_COMMITTER_EMAIL: 'system-tests@pipelineframework.org',
  GIT_COMMITTER_DATE: '2000-01-01T00:00:00Z'
});

function requireSha(value, label) {
  if (typeof value !== 'string' || !SHA_PATTERN.test(value)) {
    throw new Error(`invalid ${label}`);
  }
  return value;
}

function requireRef(value, label) {
  if (typeof value !== 'string' || value.trim() === '' || value.startsWith('-') || /[\s\0]/.test(value)) {
    throw new Error(`invalid ${label}`);
  }
  return value;
}

export function validateCheckoutPin(checkout, label = 'checkout') {
  if (checkout === undefined || checkout === null) return null;
  if (typeof checkout !== 'object' || Array.isArray(checkout)) {
    throw new Error(`${label} must be an object`);
  }
  const keys = Object.keys(checkout);
  if (checkout.mode === 'merge') {
    const allowed = ['mode', 'baseRef', 'baseSha', 'pullRequestNumber', 'testedSha'];
    if (keys.length !== allowed.length || allowed.some((key) => !Object.hasOwn(checkout, key))) {
      throw new Error(`${label} has invalid merge checkout fields`);
    }
    const baseRef = requireRef(checkout.baseRef, `${label}.baseRef`);
    const baseSha = requireSha(checkout.baseSha, `${label}.baseSha`);
    if (!Number.isSafeInteger(checkout.pullRequestNumber) || checkout.pullRequestNumber <= 0) {
      throw new Error(`invalid ${label}.pullRequestNumber`);
    }
    const testedSha = requireSha(checkout.testedSha, `${label}.testedSha`);
    return {
      mode: 'merge',
      baseRef,
      baseSha,
      pullRequestNumber: checkout.pullRequestNumber,
      testedSha
    };
  }
  if (checkout.mode === 'commit') {
    const allowed = ['mode', 'baseRef', 'testedSha'];
    if (keys.length !== allowed.length || allowed.some((key) => !Object.hasOwn(checkout, key))) {
      throw new Error(`${label} has invalid commit checkout fields`);
    }
    const baseRef = requireRef(checkout.baseRef, `${label}.baseRef`);
    const testedSha = requireSha(checkout.testedSha, `${label}.testedSha`);
    return {
      mode: 'commit',
      baseRef,
      testedSha
    };
  }
  throw new Error(`unsupported ${label}.mode: ${checkout.mode}`);
}

export function checkoutPinForTarget(target) {
  if (target.merged) {
    if (target.testedSha === target.sourceSha) return null;
    return validateCheckoutPin({
      mode: 'commit',
      baseRef: target.baseRef,
      testedSha: target.testedSha
    }, `checkout for ${target.component}`);
  }
  return validateCheckoutPin({
    mode: 'merge',
    baseRef: target.baseRef,
    baseSha: target.baseSha,
    pullRequestNumber: target.pullRequestNumber,
    testedSha: target.testedSha
  }, `checkout for ${target.component}`);
}

export async function checkoutCompatibilitySource({
  destination,
  remoteUrl,
  component,
  sourceSha,
  baseRef,
  baseSha,
  pullRequestNumber,
  merged,
  expectedTestedSha,
  strictPrHead = false
}) {
  requireSha(sourceSha, `sourceSha for ${component}`);
  requireRef(baseRef, `baseRef for ${component}`);
  await mkdir(destination, {recursive: true});
  await run('git', ['init', '--quiet', destination]);
  await run('git', ['-C', destination, 'remote', 'add', 'origin', remoteUrl]);
  await run('git', ['-C', destination, '-c', 'protocol.version=2', 'fetch', '--quiet', '--no-tags', 'origin', '--', baseRef]);

  let testedSha;
  if (merged) {
    testedSha = requireSha(expectedTestedSha, `testedSha for ${component}`);
    if (!(await containsCommit(destination, testedSha))) {
      throw new Error(`merged commit for ${component} is not on ${baseRef}`);
    }
    await run('git', ['-C', destination, 'checkout', '--quiet', '--detach', testedSha]);
  } else {
    requireSha(baseSha, `baseSha for ${component}`);
    if (!Number.isSafeInteger(pullRequestNumber) || pullRequestNumber <= 0) {
      throw new Error(`invalid pullRequestNumber for ${component}`);
    }
    if (!(await containsCommit(destination, baseSha))) {
      throw new Error(`base commit for ${component} is not on ${baseRef}`);
    }
    if (strictPrHead) {
      await run('git', ['-C', destination, '-c', 'protocol.version=2', 'fetch', '--quiet', '--no-tags', 'origin', `refs/pull/${pullRequestNumber}/head`]);
      const fetchedHead = (await capture('git', ['-C', destination, 'rev-parse', 'FETCH_HEAD'])).trim();
      if (fetchedHead !== sourceSha) throw new Error(`PR head for ${component} moved after resolution`);
    } else {
      await fetchPinnedPullRequestCommit(destination, sourceSha, pullRequestNumber, component);
    }
    await run('git', ['-C', destination, 'checkout', '--quiet', '--detach', baseSha]);
    await run('git', ['-C', destination, '-c', 'user.name=TPF System Tests', '-c', 'user.email=system-tests@pipelineframework.org', 'merge', '--quiet', '--no-ff', '--no-commit', sourceSha]);
    const tree = (await capture('git', ['-C', destination, 'write-tree'])).trim();
    testedSha = (await capture('git', ['-C', destination, 'commit-tree', tree, '-p', baseSha, '-p', sourceSha], {
      env: {...process.env, ...DETERMINISTIC_GIT_ENV},
      input: `TPF compatibility merge: ${component}\n`
    })).trim();
    await run('git', ['-C', destination, 'reset', '--quiet', '--hard', testedSha]);
    if (expectedTestedSha !== undefined) {
      requireSha(expectedTestedSha, `expected testedSha for ${component}`);
      if (testedSha !== expectedTestedSha) {
        throw new Error(`checkout for ${component} resolved ${testedSha}, expected ${expectedTestedSha}`);
      }
    }
  }

  const actual = (await capture('git', ['-C', destination, 'rev-parse', 'HEAD'])).trim();
  if (actual !== testedSha) {
    throw new Error(`checkout for ${component} resolved ${actual}, expected ${testedSha}`);
  }
  return actual;
}

async function fetchPinnedPullRequestCommit(destination, sourceSha, pullRequestNumber, component) {
  try {
    await run('git', ['-C', destination, '-c', 'protocol.version=2', 'fetch', '--quiet', '--no-tags', 'origin', sourceSha]);
  } catch {
    await run('git', ['-C', destination, '-c', 'protocol.version=2', 'fetch', '--quiet', '--no-tags', 'origin', `refs/pull/${pullRequestNumber}/head`]);
  }
  try {
    await capture('git', ['-C', destination, 'cat-file', '-e', `${sourceSha}^{commit}`]);
  } catch {
    throw new Error(`pinned PR commit ${sourceSha} for ${component} is unavailable`);
  }
}

async function containsCommit(destination, sha) {
  try {
    await capture('git', ['-C', destination, 'merge-base', '--is-ancestor', sha, 'FETCH_HEAD']);
    return true;
  } catch {
    return false;
  }
}

function run(command, arguments_, options = {}) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn(command, arguments_, {...options, stdio: 'inherit', shell: false});
    child.once('error', reject);
    child.once('exit', (code, signal) => {
      if (code === 0) resolvePromise();
      else reject(new Error(`${command} failed with ${signal === null ? `exit code ${code}` : `signal ${signal}`}`));
    });
  });
}

function capture(command, arguments_, options = {}) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn(command, arguments_, {...options, stdio: ['pipe', 'pipe', 'inherit'], shell: false});
    let output = '';
    if (options.input === undefined) child.stdin.end();
    else child.stdin.end(options.input);
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk) => { output += chunk; });
    child.once('error', reject);
    child.once('exit', (code, signal) => {
      if (code === 0) resolvePromise(output);
      else reject(new Error(`${command} failed with ${signal === null ? `exit code ${code}` : `signal ${signal}`}`));
    });
  });
}
