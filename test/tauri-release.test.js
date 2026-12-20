'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');

const root = path.resolve(__dirname, '..');
const licenses = [
  ['LICENSE', 'licenses/AGPL-3.0-only.txt'],
  ['LICENSING.md', 'licenses/LICENSING.md'],
  ['THIRD_PARTY_LICENSES.md', 'licenses/THIRD_PARTY_LICENSES.md'],
  ['vendor/libquarkpan/LICENSE', 'licenses/libquarkpan/LICENSE'],
];

function runStageScript(t, extraEnv) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'qdl-stage-hub-'));
  t.after(() => fs.rmSync(cwd, { recursive: true, force: true }));
  const hubDir = path.join(cwd, 'crates', 'quark-core', 'src');
  const hubPath = path.join(hubDir, 'hub.rs');
  fs.mkdirSync(hubDir, { recursive: true });
  fs.writeFileSync(hubPath, '// public offline Hub\n');
  const result = spawnSync(
    process.execPath,
    [path.join(root, 'scripts/stage-official-hub.mjs')],
    {
      cwd,
      encoding: 'utf8',
      env: {
        ...process.env,
        OVERLAY_SHA256: '',
        OVERLAY_B64: '',
        ALLOW_PUBLIC_BUILD: '',
        BUILD_RECEIPT: 'dist-release/build-input.sha256',
        ...extraEnv,
      },
    }
  );
  return {
    cwd,
    hubPath,
    receiptPath: path.join(cwd, 'dist-release', 'build-input.sha256'),
    result,
  };
}

test('desktop bundles declare and copy the complete release license set', t => {
  const config = JSON.parse(
    fs.readFileSync(path.join(root, 'src-tauri/tauri.conf.json'), 'utf8')
  );
  assert.equal(config.bundle.license, 'AGPL-3.0-only');
  assert.equal(config.bundle.licenseFile, '../LICENSE');
  for (const [source, target] of licenses) {
    assert.equal(
      config.bundle.resources[`../${source}`],
      target,
      `${source} must be mapped into every desktop bundle`
    );
  }

  const destination = fs.mkdtempSync(path.join(os.tmpdir(), 'qdl-release-licenses-'));
  t.after(() => fs.rmSync(destination, { recursive: true, force: true }));
  const result = spawnSync(
    process.execPath,
    [path.join(root, 'scripts/copy-release-licenses.mjs'), destination],
    { encoding: 'utf8' }
  );
  assert.equal(result.status, 0, result.stderr);
  for (const [source, target] of licenses) {
    assert.deepEqual(
      fs.readFileSync(path.join(destination, target)),
      fs.readFileSync(path.join(root, source))
    );
  }
});

test('release workflow stages the public offline Hub without private secrets', t => {
  const { hubPath, receiptPath, result } = runStageScript(t, {
    ALLOW_PUBLIC_BUILD: 'true',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /public offline Hub module/);
  assert.equal(fs.readFileSync(hubPath, 'utf8'), '// public offline Hub\n');
  const expected = createHash('sha256')
    .update('qdl-public-offline-hub-v1\n')
    .digest('hex');
  assert.equal(fs.readFileSync(receiptPath, 'utf8').trim(), expected);
});

test('official release builds still require the private Hub overlay', t => {
  const { receiptPath, result } = runStageScript(t, {});
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /QDL_PRIVATE_OVERLAY_SHA256/);
  assert.equal(fs.existsSync(receiptPath), false);
});

test('public release mode gates private overlay and Hub publication explicitly', () => {
  const workflow = fs.readFileSync(
    path.join(root, '.github', 'workflows', 'release.yml'),
    'utf8'
  ).replace(/\r\n/g, '\n');
  assert.match(workflow, /allow_public_build:[\s\S]{0,160}type: boolean/);
  assert.equal(
    workflow.match(/ALLOW_PUBLIC_BUILD: \$\{\{ inputs\.allow_public_build \}\}/g)?.length,
    5
  );
  assert.match(
    workflow,
    /- name: Stage and verify Hub packages\n\s+if: inputs\.allow_public_build != true/
  );
  assert.match(
    workflow,
    /- name: Activate the complete Hub release\n\s+if: inputs\.allow_public_build != true/
  );
});
