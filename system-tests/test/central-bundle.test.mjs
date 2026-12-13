import test from 'node:test';
import {execFileSync} from 'node:child_process';

test('combined Central bundle staging, validation, closure, dry-run, and recovery regressions', () => {
  execFileSync('python3', ['-B', '-m', 'unittest', 'discover', '-s', 'system-tests/test', '-p', 'test_central_bundle.py'], {
    cwd: new URL('../../', import.meta.url), stdio: 'pipe'
  });
});
