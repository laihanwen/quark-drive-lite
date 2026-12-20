import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { brotliDecompressSync, gunzipSync } from 'node:zlib';

function writeBuildReceipt(fingerprint) {
  const receipt = process.env.BUILD_RECEIPT;
  if (receipt) {
    mkdirSync(dirname(receipt), { recursive: true });
    writeFileSync(receipt, fingerprint + '\n');
  }
}

function assertPublicHubModule() {
  const hubPath = join('crates', 'quark-core', 'src', 'hub.rs');
  if (!existsSync(hubPath)) {
    throw new Error('The public Hub module is missing.');
  }
  return hubPath;
}

function stagePublicBuild() {
  if (process.argv[2] === '--preflight') return;
  assertPublicHubModule();
  const fingerprint = createHash('sha256')
    .update('qdl-public-offline-hub-v1\n')
    .digest('hex');
  writeBuildReceipt(fingerprint);
  process.stdout.write('Using the public offline Hub module.\n');
}

function stageOfficialBuild() {
  const expectedOverlayHash = process.env.OVERLAY_SHA256;
  if (!/^[0-9a-f]{64}$/.test(expectedOverlayHash ?? '')) {
    throw new Error('QDL_PRIVATE_OVERLAY_SHA256 must be the SHA-256 of the uncompressed overlay.');
  }

  if (process.argv[2] === '--preflight') {
    if (!process.env.OVERLAY_B64?.trim()) {
      throw new Error('Official Hub overlay input is missing.');
    }
    return;
  }

  let overlay;
  try {
    const encoded = Buffer.from(process.env.OVERLAY_B64 ?? '', 'base64');
    overlay = encoded.length >= 2 && encoded[0] === 0x1f && encoded[1] === 0x8b
      ? gunzipSync(encoded)
      : brotliDecompressSync(encoded);
  } catch {
    throw new Error('The official Hub overlay could not be decoded.');
  }
  if (createHash('sha256').update(overlay).digest('hex') !== expectedOverlayHash) {
    throw new Error('The official Hub overlay failed its SHA-256 check.');
  }

  const hubPath = assertPublicHubModule();
  writeFileSync(hubPath, overlay);
  const fingerprint = createHash('sha256')
    .update('qdl-official-hub-v1\n' + expectedOverlayHash)
    .digest('hex');
  writeBuildReceipt(fingerprint);
  process.stdout.write('Verified and staged the official Hub overlay.\n');
}

if (process.env.ALLOW_PUBLIC_BUILD === 'true') {
  stagePublicBuild();
} else {
  stageOfficialBuild();
}
