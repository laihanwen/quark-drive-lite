import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const destination = process.argv[2];
if (!destination) {
  console.error('Usage: node scripts/copy-release-licenses.mjs <destination-directory>');
  process.exit(2);
}

const licenses = [
  ['LICENSE', 'licenses/AGPL-3.0-only.txt'],
  ['LICENSING.md', 'licenses/LICENSING.md'],
  ['THIRD_PARTY_LICENSES.md', 'licenses/THIRD_PARTY_LICENSES.md'],
  ['vendor/libquarkpan/LICENSE', 'licenses/libquarkpan/LICENSE'],
];

for (const [sourceRelative, targetRelative] of licenses) {
  const source = path.join(root, sourceRelative);
  const target = path.join(path.resolve(destination), targetRelative);
  const stat = fs.statSync(source);
  if (!stat.isFile() || stat.size === 0) {
    throw new Error(`Release license source is missing or empty: ${sourceRelative}`);
  }
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.copyFileSync(source, target);
}
