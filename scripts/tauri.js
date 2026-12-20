'use strict';
const { spawn, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const { homedir } = require('node:os');
const { root, target, env } = require('./build-env');
const args = process.argv.slice(2);
const web = args[0] === 'build-web';
const cli = web ? null : require.resolve('@tauri-apps/cli/tauri.js');
const release = web || (args[0] === 'build' && !args.includes('--debug'));
const targetIndex = args.indexOf('--target');
const triple = targetIndex >= 0 ? args[targetIndex + 1] : args.find(a => a.startsWith('--target='))?.slice(9);
let targetPlatform = process.platform;
if (triple?.includes('-windows-')) targetPlatform = 'win32';
else if (triple?.includes('-linux-')) targetPlatform = 'linux';
else if (triple?.endsWith('-apple-darwin')) targetPlatform = 'darwin';
const releaseTarget = path.join(target, ...(triple ? [triple] : []), 'release');
const remap = new Map([
  [root, '/src'],
  [path.resolve(env.CARGO_HOME || path.join(homedir(), '.cargo')), '/cargo'],
  [path.resolve(target), '/build'],
]);
const buildEnv = { ...env };
const releaseLicenses = [
  'licenses/AGPL-3.0-only.txt',
  'licenses/LICENSING.md',
  'licenses/THIRD_PARTY_LICENSES.md',
  'licenses/libquarkpan/LICENSE',
];
if (release) {
  const userFlags = env.CARGO_ENCODED_RUSTFLAGS !== undefined
    ? env.CARGO_ENCODED_RUSTFLAGS.split('\x1f').filter(Boolean)
    : (env.RUSTFLAGS || '').split(/\s+/).filter(Boolean);
  const remaps = [...remap].map(([dir, replacement]) => `--remap-path-prefix=${dir}=${replacement}`);
  buildEnv.CARGO_ENCODED_RUSTFLAGS = [...userFlags, ...remaps].join('\x1f');
}

if (args[0] === 'build' && targetPlatform === 'darwin' && !args.some(a => a === '--bundles' || a.startsWith('--bundles='))) args.push('--bundles', 'app');
const command = web ? 'cargo' : process.execPath;
const commandArgs = web ? ['build', '--release', '--locked', '-p', 'quark-web', ...args.slice(1)] : [cli, ...args];
const child = spawn(command, commandArgs, {cwd: root, stdio:'inherit', env: buildEnv});
child.on('error', e => {process.stderr.write(e.message+'\n');process.exitCode=1;});
child.on('exit', (code, signal) => {
  if (signal) { process.kill(process.pid, signal); return; }
  process.exitCode = code;
  if (code !== 0 || !release) return;
  try {
    const suffix = targetPlatform === 'win32' ? '.exe' : '';
    const binaryPath = path.join(releaseTarget, (web ? 'quark-web' : 'quark-drive-lite-tauri') + suffix);
    const binary = fs.readFileSync(binaryPath);
    for (const [dir, replacement] of remap) {
      const variants = new Set([dir, dir.split(path.sep).join('/')]);
      if ([...variants].some(value => (
        binary.includes(Buffer.from(value)) || binary.includes(Buffer.from(value, 'utf16le'))
      ))) {
        throw new Error(`Release binary contains an unremapped ${replacement} build path.`);
      }
    }
    if (targetPlatform === 'darwin') {
      const segments = spawnSync('otool', ['-l', binaryPath], { encoding: 'utf8' });
      if (segments.status !== 0 || /segname\s+__DWARF/.test(segments.stdout)
          || /nlocalsym\s+[1-9]/.test(segments.stdout)) {
        throw new Error('macOS release retains debug sections or local symbols.');
      }
    } else if (targetPlatform === 'linux') {
      const sections = spawnSync('readelf', ['-SW', binaryPath], { encoding: 'utf8' });
      if (sections.status !== 0 || /\.(?:debug_\w+|zdebug_\w+|symtab)\s/.test(sections.stdout)) {
        throw new Error('Linux release retains debug sections or local symbols.');
      }
    } else if (targetPlatform === 'win32') {
      const header = binary.readUInt32LE(0x3c);
      if (binary.toString('binary', header, header + 4) !== 'PE\0\0'
          || binary.readUInt32LE(header + 12) !== 0 || binary.readUInt32LE(header + 16) !== 0) {
        throw new Error('Windows release retains a COFF symbol table or the PE header is invalid.');
      }
    }
    console.log('Release binary source path and symbol checks passed.');
  } catch (error) {
    process.stderr.write(error.message + '\n');
    process.exitCode = 1;
    return;
  }
  if (web || targetPlatform !== 'darwin' || process.platform !== 'darwin' || args.includes('--no-bundle')) return;
  const config = JSON.parse(fs.readFileSync(path.join(root, 'src-tauri/tauri.conf.json'), 'utf8'));
  const app = path.join(releaseTarget, 'bundle/macos', config.productName + '.app');
  if (!fs.existsSync(app)) return;
  for (const relative of releaseLicenses) {
    const license = path.join(app, 'Contents/Resources', relative);
    if (!fs.existsSync(license) || fs.statSync(license).size === 0) {
      process.stderr.write(`macOS bundle is missing release license resource: ${relative}\n`);
      process.exitCode = 1;
      return;
    }
  }
  const verify = () => spawnSync('codesign', ['--verify', '--deep', '--strict', app], { stdio: 'ignore' });
  if (verify().status === 0) return;
  // Some unsigned Tauri bundles retain only the executable's resource seal.
  // Seal the complete local bundle; never replace a configured signing identity.
  if (env.APPLE_SIGNING_IDENTITY || spawnSync('codesign', ['--force', '--deep', '--sign', '-', app], { stdio: 'inherit' }).status !== 0 || verify().status !== 0) {
    process.stderr.write('macOS bundle signature verification failed\n'); process.exitCode = 1;
  }
});
