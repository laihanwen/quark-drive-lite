'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const root = path.join(__dirname, '..');
const renderer = path.join(root, 'src', 'renderer');
const html = fs.readFileSync(path.join(renderer, 'index.html'), 'utf8');
const css = fs.readFileSync(path.join(renderer, 'ui-refactor.css'), 'utf8');
const app = fs.readFileSync(path.join(renderer, 'app.js'), 'utf8');
const dialogComponents = fs.readFileSync(path.join(renderer, 'dialog-components.js'), 'utf8');
const transferCenter = fs.readFileSync(path.join(renderer, 'transfer-center.js'), 'utf8');
const settingsCenter = fs.readFileSync(path.join(renderer, 'settings-center.js'), 'utf8');
const rendererModules = [app, dialogComponents, transferCenter, settingsCenter].join('\n');
const webMain = fs.readFileSync(path.join(root, 'crates', 'quark-web', 'src', 'main.rs'), 'utf8');
const snapshotStore = fs.readFileSync(path.join(renderer, 'snapshot-store.js'), 'utf8');
const preview = fs.readFileSync(path.join(renderer, 'feature-preview.js'), 'utf8');
const hotUi = fs.readFileSync(path.join(root, 'crates', 'quark-core', 'src', 'hot_ui.rs'), 'utf8');
const hotUiPublisher = fs.readFileSync(path.join(root, 'scripts', 'publish-ui-hotfix.mjs'), 'utf8');
const nativeMain = ['main.rs', 'window_lifecycle.rs', 'ipc_and_updates.rs', 'windows_session.rs']
  .map(name => fs.readFileSync(path.join(root, 'src-tauri', 'src', name), 'utf8'))
  .join('\n');
const themeInit = fs.readFileSync(path.join(renderer, 'theme-init.js'), 'utf8');

test('UI refactor stylesheet stays local and loads after the legacy theme', () => {
  const legacyIndex = html.indexOf('<link rel="stylesheet" href="styles.css">');
  const refactorIndex = html.indexOf('<link rel="stylesheet" href="ui-refactor.css">');

  assert.ok(legacyIndex >= 0, 'styles.css should be linked');
  assert.ok(refactorIndex > legacyIndex, 'ui-refactor.css should override styles.css');
  assert.doesNotMatch(css, /@import\s|url\(\s*['"]?https?:/i);
  assert.match(css, /@media\s*\(prefers-reduced-motion:\s*reduce\)/);
});

test('directory snapshots live in a bounded local renderer module', () => {
  const snapshotIndex = html.indexOf('<script src="snapshot-store.js" defer></script>');
  const appIndex = html.indexOf('<script src="app.js" defer></script>');
  assert.ok(snapshotIndex >= 0 && snapshotIndex < appIndex);
  assert.match(snapshotStore, /MAX_DIRECTORIES = 4/);
  assert.match(snapshotStore, /MAX_ITEMS = 300/);
  assert.doesNotMatch(snapshotStore, /https?:\/\//);
});

test('settings, transfer and dialog modules are local dependencies served by both runtimes', () => {
  const appIndex = html.indexOf('<script src="app.js" defer></script>');
  for (const name of ['dialog-components.js', 'transfer-center.js', 'settings-center.js']) {
    const index = html.indexOf(`<script src="${name}" defer></script>`);
    assert.ok(index >= 0 && index < appIndex, `${name} must load before app.js`);
    assert.ok(webMain.includes(`"/${name}" => Some(`), `${name} must be served by quark-web`);
  }
  assert.ok(webMain.includes('"/snapshot-store.js" => Some('));
  assert.ok(webMain.includes('"/ui-refactor.css" => Some('));
  assert.ok(webMain.includes('"/theme-init.js" => Some('));
  assert.doesNotMatch(
    [dialogComponents, transferCenter, settingsCenter].join('\n'),
    /\.innerHTML\s*=|fetch\s*\(|XMLHttpRequest|window\.qk\b/
  );
});

test('hot UI publisher and installer allowlists include the required renderer modules', () => {
  const required = [
    'theme-init.js',
    'api.js',
    'virtual-list.js',
    'snapshot-store.js',
    'dialog-components.js',
    'transfer-center.js',
    'settings-center.js',
    'app.js',
    'ui-refactor.css'
  ];
  for (const name of required) {
    assert.ok(hotUi.includes(`"${name}"`), `${name} is missing from the native hot UI allowlist`);
    assert.ok(hotUiPublisher.includes(`'${name}'`), `${name} is missing from the publisher allowlist`);
  }
});

test('light and dark semantic text tokens meet normal-text contrast', () => {
  const root = /:root\s*\{([\s\S]*?)\}/.exec(css)?.[1] || '';
  const dark = /\[data-theme="dark"\]\s*\{([\s\S]*?)\}/.exec(css)?.[1] || '';
  const token = (block, name) => new RegExp(`--${name}:\\s*(#[0-9a-f]{6})`, 'i').exec(block)?.[1];
  const luminance = hex => {
    const channels = hex.match(/[0-9a-f]{2}/ig).map(value => parseInt(value, 16) / 255)
      .map(value => value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4);
    return channels[0] * 0.2126 + channels[1] * 0.7152 + channels[2] * 0.0722;
  };
  const contrast = (left, right) => {
    const a = luminance(left);
    const b = luminance(right);
    return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
  };

  const lightPairs = [
    ['panel', 'text'], ['panel', 'text-2'], ['panel', 'text-3'],
    ['panel', 'primary'], ['panel', 'ok'], ['panel', 'warn'], ['panel', 'danger'],
    ['primary-soft', 'primary'], ['ok-soft', 'ok'], ['warn-soft', 'warn'], ['danger-soft', 'danger'],
    ['primary', 'on-primary'], ['danger', 'on-danger'],
  ];
  for (const [background, foreground] of lightPairs) {
    const ratio = contrast(token(root, background), token(root, foreground));
    assert.ok(ratio >= 4.5, `light ${foreground}/${background} contrast is ${ratio.toFixed(2)}`);
  }

  for (const foreground of ['text', 'text-2', 'text-3', 'primary', 'ok', 'warn', 'danger']) {
    const ratio = contrast(token(dark, 'panel'), token(dark, foreground));
    assert.ok(ratio >= 4.5, `dark ${foreground}/panel contrast is ${ratio.toFixed(2)}`);
  }
  for (const [background, foreground] of [['primary', 'on-primary'], ['danger', 'on-danger']]) {
    const ratio = contrast(token(dark, background), token(dark, foreground));
    assert.ok(ratio >= 4.5, `dark ${foreground}/${background} contrast is ${ratio.toFixed(2)}`);
  }
});

test('renderer exposes keyboard access to the main workspace', () => {
  assert.match(html, /<a class="skip-link" href="#main-content">跳到主要内容<\/a>/);
  assert.match(html, /<main class="main" id="main-content" tabindex="-1">/);
});

test('theme preference supports light, dark and live system changes without a first-paint flash', () => {
  const initIndex = html.indexOf('<script src="theme-init.js"></script>');
  const styleIndex = html.indexOf('<link rel="stylesheet" href="styles.css">');
  assert.ok(initIndex >= 0 && initIndex < styleIndex, 'theme-init runs before stylesheets');
  assert.match(themeInit, /matchMedia\('\(prefers-color-scheme: dark\)'\)/);
  for (const preference of ['system', 'light', 'dark']) {
    assert.match(html, new RegExp(`data-theme="${preference}"[^>]*role="radio"`));
  }
  assert.match(app, /systemThemeMedia\.addEventListener\('change', syncSystemTheme\)/);
  assert.match(app, /data-theme-preference/);
});

test('bulk delete keeps a visible semantic danger action', () => {
  assert.match(css, /\.bulk-actions \.btn-danger\s*\{[^}]*background:\s*var\(--danger\);[^}]*color:\s*var\(--on-danger\)/);
});

test('settings center uses one-panel navigation and omits the QQ group row', () => {
  assert.equal((html.match(/data-settings-section=/g) || []).length, 5);
  assert.equal((html.match(/data-settings-panel=/g) || []).length, 5);
  assert.match(html, /id="settings-search"/);
  assert.doesNotMatch(html, /id="btn-copy-qq"|项目交流 QQ 群/);
  assert.doesNotMatch(html, /class="settings-jumps"/);
  assert.match(css, /\.settings-layout\s*\{[^}]*grid-template-columns:\s*216px minmax\(0, 1fr\)/);
  assert.match(css, /\.topbar-tools \.search-kbd\s*\{\s*display:\s*none/);
});

test('native transfers, notifications, account popover and docked bulk actions are wired', () => {
  assert.doesNotMatch(html, /motrix|MDXP/i);
  assert.match(html, /id="btn-notifications"/);
  assert.match(html, /id="notif-popover"/);
  assert.match(html, /id="account-popover"/);
  assert.doesNotMatch(html, /普通通道\/回退下载/);
  assert.match(html, /Rust 原生/);
  assert.match(rendererModules, /settings-row-filtered/);
  assert.doesNotMatch(css, /motrix/i);
  assert.match(css, /\.bulkbar\s*\{[^}]*position:\s*static/);
  assert.match(css, /\.settings-row-filtered,\s*\.settings-card-filtered/);
});

test('native download phases and WebView memory budgets are present', () => {
  assert.match(app, /verifying: '校验文件'/);
  assert.match(app, /publishing: '发布文件'/);
  assert.match(app, /DIR_CACHE_MAX_ITEMS = 6000/);
  assert.match(app, /DIR_CACHE_MAX_ENTRY_ITEMS = 2000/);
  assert.match(app, /function trimInactiveCaches\(\)/);
  assert.match(app, /scheduleBackgroundMemoryTrim\(\)/);
  assert.match(app, /界面内存：/);
  assert.match(preview, /player\.destroy\(\)/);
  assert.match(preview, /media\.removeAttribute\('src'\)/);
  assert.match(preview, /stage\.replaceChildren\(\)/);
});

test('background WebView release, segmented downloads and lazy settings are wired', () => {
  assert.match(html, /id="set-down-segments"/);
  assert.match(html, /id="set-release-webview"/);
  assert.match(html, /id="set-close-action"/);
  assert.match(html, /value="ask">每次询问/);
  assert.match(rendererModules, /function deferUnusedSettingsPanels/);
  assert.match(rendererModules, /function deferFeedbackView/);
  assert.match(rendererModules, /function closeActionDialog\(/);
  assert.match(app, /typeof API\.app\.onCloseRequested === 'function'/);
  assert.match(app, /API\.app\.onCloseRequested\(function \(payload\)/);
  assert.match(app, /API\.app\.consumeCloseRequest\(\)/);
  assert.match(app, /API\.app\.closeChoice\(choice\)/);
  assert.match(app, /window\.__qdlPrepareBackground = prepareBackgroundRelease/);
  assert.match(nativeMain, /fn setup_tray\(/);
  assert.match(nativeMain, /fn schedule_main_release\(/);
  assert.match(nativeMain, /CloseDisposition::Ask/);
  assert.match(nativeMain, /app\.closeChoice/);
  assert.match(nativeMain, /window\.__qdlPrepareBackground/);
});

test('transfer center exposes a scan-friendly four-metric summary', () => {
  for (const id of [
    'transfer-metric-active',
    'transfer-metric-paused',
    'transfer-metric-finished',
    'transfer-metric-failed',
  ]) {
    assert.match(html, new RegExp(`id="${id}"`));
    assert.match(app, new RegExp(`\\$\\('${id}'\\)`));
  }

  assert.match(rendererModules, /el\.transferMetricActive\.textContent = String\(active\)/);
  assert.match(rendererModules, /el\.transferMetricPaused\.textContent = String\(paused\)/);
  assert.match(rendererModules, /el\.transferMetricFinished\.textContent = String\(finished\)/);
  assert.match(rendererModules, /el\.transferMetricFailed\.textContent = String\(failed\)/);
  assert.match(html, /id="transfers-summary"[^>]*role="status"[^>]*aria-live="polite"/);
});
