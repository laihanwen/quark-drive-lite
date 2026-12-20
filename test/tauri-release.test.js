'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const root = path.resolve(__dirname, '..');
const licenses = [
  ['LICENSE', 'licenses/AGPL-3.0-only.txt'],
  ['LICENSING.md', 'licenses/LICENSING.md'],
  ['THIRD_PARTY_LICENSES.md', 'licenses/THIRD_PARTY_LICENSES.md'],
  ['vendor/libquarkpan/LICENSE', 'licenses/libquarkpan/LICENSE'],
];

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
