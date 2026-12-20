'use strict';

window.QDLTransferCenter = {
  create: function (ctx) {
    var API = ctx.API;
    var state = ctx.state;
    var el = ctx.el;
    var h = ctx.h;
    var icon = ctx.icon;
    var runtime = ctx.runtime;
    var transferMap = ctx.transferMap;
    var transferSigs = ctx.transferSigs;
    var transferSelected = ctx.transferSelected;
    var shareTaskOrigin = ctx.shareTaskOrigin;
    var TRANSFER_PAGE_SIZE = ctx.TRANSFER_PAGE_SIZE;
    var STATUS_TEXT = ctx.STATUS_TEXT;
    var PHASE_TEXT = ctx.PHASE_TEXT;
    var isWebRuntime = ctx.isWebRuntime;
    var fmtSize = ctx.fmtSize;
    var fmtSpeed = ctx.fmtSpeed;
    var fmtEta = ctx.fmtEta;
    var friendlyErrorMessage = ctx.friendlyErrorMessage;
    var updateClosePolicySummary = ctx.updateClosePolicySummary;
    var hasActiveLargeDownload = ctx.hasActiveLargeDownload;
    var findBanner = ctx.findBanner;
    var clearBanner = ctx.clearBanner;
    var handleTransferCompletionRefresh = ctx.handleTransferCompletionRefresh;
    var setView = ctx.setView;
    var openShareImportModal = ctx.openShareImportModal;
    var navigate = ctx.navigate;
    var toast = ctx.toast;
    var reportError = ctx.reportError;
    var confirmDialog = ctx.confirmDialog;

  function canRemoveTransfer(task) {
    return ['paused', 'error', 'canceled', 'done'].includes(task.status);
  }

  function transferActions(t) {
    var acts = [];
    if (t.status === 'running' || t.status === 'pending') {
      acts.push({ key: 'pause', title: '暂停', icon: 'pause' });
      acts.push({ key: 'cancel', title: '取消', icon: 'cancel', danger: true });
    } else if (t.status === 'paused') {
      acts.push({ key: 'resume', title: '继续', icon: 'resume' });
      acts.push({ key: 'cancel', title: '取消', icon: 'cancel', danger: true });
    } else if (t.status === 'error') {
      if (t.errorCode === 'SHARE_DIRECT_FORBIDDEN') {
        if (shareTaskOrigin.has(String(t.id)) || t.sharePwdId) {
          acts.push({ key: 'saveShare', title: '转存到网盘…', icon: 'folder-plus' });
        }
      } else {
        acts.push({ key: 'retry', title: '重试', icon: 'retry' });
      }
      acts.push({ key: 'cancel', title: '取消', icon: 'cancel', danger: true });
    } else if (t.status === 'canceled') {
      acts.push({ key: 'retry', title: '重试', icon: 'retry' });
    } else if (isWebRuntime()) {
      if (t.kind === 'download' && t.webDownloadable !== false) {
        acts.push({ key: 'open', title: '保存到本机', icon: 'download' });
      } else if (t.kind === 'upload' && t.pdirFid) {
        acts.push({ key: 'locateCloud', title: '在网盘中查看', icon: 'folder-open' });
      }
    } else {
      acts.push({ key: 'open', title: '打开所在文件夹', icon: 'folder-open' });
    }
    if (t.status === 'done' || t.status === 'canceled' || t.status === 'error') {
      acts.push({ key: 'clear', title: '清除记录', icon: 'close' });
    }
    return acts;
  }

  function transferSubdirHint(t) {
    if (!t || t.kind !== 'download' || !t.localDir) return '';
    var base = String(state.settings.downloadDir || '').replace(/[\\/]+$/, '');
    var dir = String(t.localDir).replace(/[\\/]+$/, '');
    if (!base || dir.length <= base.length) return '';
    if (dir.slice(0, base.length) !== base) return '';
    var rest = dir.slice(base.length);
    if (rest[0] !== '/' && rest[0] !== '\\') return '';
    return rest.slice(1).replace(/\\/g, '/');
  }

  function transferRowSig(t) {
    return [t.status, t.phase || '', t.transferred, t.size, t.speed, t.eta,
      t.verifyTotal || 0, t.verifyDone || 0, t.verifyBps || 0,
      t.verifyEta == null ? -1 : t.verifyEta, t.resumedFrom || 0,
      t.error || '', t.errorCode || '', t.attempts || 0, t.name || '',
      t.localDir || '', !!t.persistenceWarning, t.webDownloadable !== false ? 1 : 0].join('|');
  }

  function createTransferRow(t) {
    var row = h('div', 'trow');
    row.dataset.id = t.id;
    var select = h('input', 'tselect');
    select.type = 'checkbox';
    row.appendChild(select);

    var ic = h('span', 'ticon');
    ic.appendChild(icon(t.kind === 'upload' ? 'upload' : 'download'));
    row.appendChild(ic);

    var info = h('div', 'tinfo');
    var line1 = h('div', 'tname-row');
    var tname = h('span', 'tname', t.name);
    tname.title = t.name;
    line1.appendChild(tname);
    line1.appendChild(h('span', 'tdir ' + (t.kind === 'upload' ? 'up' : 'down'), t.kind === 'upload' ? '上传' : '下载'));
    var tpct = h('span', 'tpct', '');
    line1.appendChild(tpct);
    info.appendChild(line1);

    var meta = h('div', 'tmeta');
    var stateEl = h('span', 'tstate', STATUS_TEXT[t.status] || t.status);
    var subdirEl = h('span', 'tsubdir', '');
    subdirEl.hidden = true;
    var bytesEl = h('span', 'tbytes', '');
    var spEl = h('span', 'tspeed', '');
    var etaEl = h('span', 'teta', '');
    var terr = h('span', 'terror');
    terr.hidden = true;
    meta.appendChild(stateEl);
    meta.appendChild(h('span', 'tdot', '·'));
    meta.appendChild(bytesEl);
    meta.appendChild(subdirEl);
    meta.appendChild(spEl);
    meta.appendChild(etaEl);
    meta.appendChild(terr);
    info.appendChild(meta);

    var bar = h('div', 'tbar');
    var barFill = h('i');
    bar.appendChild(barFill);
    info.appendChild(bar);
    row.appendChild(info);

    var ops = h('div', 'tops');
    ops.dataset.ops = '';
    row.appendChild(ops);

    row._refs = {
      select: select,
      tname: tname,
      tpct: tpct,
      barFill: barFill,
      stateEl: stateEl,
      subdirEl: subdirEl,
      bytesEl: bytesEl,
      spEl: spEl,
      etaEl: etaEl,
      errEl: terr,
      ops: ops
    };

    updateTransferRow(row, t);
    return row;
  }

  function updateTransferRow(row, t) {
    var r = row._refs;
    if (!r) return;
    var pct = t.size > 0 ? Math.min(100, Math.max(0, (t.transferred / t.size) * 100)) : (t.status === 'done' ? 100 : 0);
    var pctStyle = pct.toFixed(2).replace(/\.00$/, '') + '%';
    if (r.barFill.dataset.pct !== pctStyle) {
      r.barFill.dataset.pct = pctStyle;
      r.barFill.style.width = pctStyle;
    }
    var pctLabel = Math.round(pct) + '%';
    if (r.tpct.textContent !== pctLabel) r.tpct.textContent = pctLabel;
    var fullTitle = t.name + (t.localDir ? (' — ' + t.localDir) : '');
    if (r.tname.textContent !== t.name) r.tname.textContent = t.name;
    if (r.tname.title !== fullTitle) r.tname.title = fullTitle;
    if (r.subdirEl) {
      var sub = transferSubdirHint(t);
      r.subdirEl.hidden = !sub;
      if (sub) {
        var subText = '目录：' + sub;
        if (r.subdirEl.textContent !== subText) {
          r.subdirEl.textContent = subText;
          r.subdirEl.title = t.localDir || sub;
        }
      }
    }

    var selectable = API.has('transfer', 'remove') && canRemoveTransfer(t);
    row.classList.toggle('has-select', selectable);
    r.select.hidden = !selectable;
    r.select.setAttribute('aria-label', '选择任务 ' + t.name);
    var stText = STATUS_TEXT[t.status] || t.status;
    if (t.status === 'running' && t.phase) {
      stText = PHASE_TEXT[t.phase] || t.phase;
      if (t.phase === 'retrying' && t.attempts > 1) stText += ' · 第 ' + t.attempts + ' 次';
      if (t.phase === 'verifying' && Number(t.verifyTotal) > 0) {
        var verifyPercent = Math.max(0, Math.min(100, Math.round(
          (Number(t.verifyDone) || 0) * 100 / Number(t.verifyTotal)
        )));
        stText += ' · ' + verifyPercent + '%';
        if (Number(t.verifyBps) > 0) stText += ' · ' + fmtSpeed(t.verifyBps);
        if (Number(t.verifyEta) >= 0) stText += ' · ' + fmtEta(t.verifyEta);
      }
    }
    if (r.stateEl.textContent !== stText) r.stateEl.textContent = stText;
    row.dataset.status = t.status;

    var bytes = (t.sizeKnown === false || t.size == null)
      ? (fmtSize(t.transferred) + ' / 未知大小')
      : (fmtSize(t.transferred) + ' / ' + fmtSize(t.size));
    if (t.resumedFrom > 0) bytes += ' · 已续传 ' + fmtSize(t.resumedFrom);
    if (r.bytesEl.textContent !== bytes) r.bytesEl.textContent = bytes;

    var showRate = t.status === 'running' && (!t.phase || t.phase === 'downloading' || t.phase === 'retrying');
    var sp = showRate ? fmtSpeed(t.speed) : '';
    if (r.spEl.textContent !== sp) r.spEl.textContent = sp;

    var eta = showRate ? fmtEta(t.eta) : '';
    if (r.etaEl.textContent !== eta) r.etaEl.textContent = eta;

    var errText = t.status === 'error'
      ? ('失败：' + friendlyErrorMessage({ code: t.errorCode, message: t.error }, '未知错误') +
        (t.errorCode ? '（' + t.errorCode + '）' : '') +
        (t.attempts ? ' · 已尝试 ' + t.attempts + ' 次' : ''))
      : '';
    if (t.persistenceWarning) errText += (errText ? ' · ' : '') + '任务状态尚未保存，请检查应用资料目录和磁盘空间';
    var showErr = !!errText;
    if (r.errEl.hidden === showErr) r.errEl.hidden = !showErr;
    if (r.errEl.textContent !== errText) r.errEl.textContent = errText;

    var acts = transferActions(t);
    var wantKeys = acts.map(function (a) { return a.key; }).join(',');
    if (r.ops.dataset.ops !== wantKeys) {
      r.ops.dataset.ops = wantKeys;
      r.ops.textContent = '';
      acts.forEach(function (a) {
        var b = h('button', 'op' + (a.danger ? ' danger' : ''));
        b.type = 'button';
        b.dataset.tact = a.key;
        b.title = a.title;
        b.setAttribute('aria-label', a.title);
        b.appendChild(icon(a.icon));
        r.ops.appendChild(b);
      });
    }
  }

  function matchTransferFilter(t) {
    if (state.transferQuery && !String(t.name || '').toLowerCase().includes(state.transferQuery)) return false;
    var f = state.transferFilter;
    if (f === 'all') return true;
    if (f === 'active') return t.status === 'running' || t.status === 'pending';
    if (f === 'paused') return t.status === 'paused';
    if (f === 'done') return t.status === 'done';
    if (f === 'error' || f === 'canceled') return t.status === f;
    return true;
  }

  function updateTransferBadgesOnly() {
    var list = state.transfers || [];
    var active = 0;
    var activeDown = 0;
    var activeUp = 0;
    var doneCount = 0;
    var downSpeed = 0;
    var upSpeed = 0;
    var activeTotalBytes = 0;
    var activeDoneBytes = 0;
    var activePctSum = 0;
    var primaryTask = null;
    for (var i = 0; i < list.length; i++) {
      var t = list[i];
      if (t.status === 'done') {
        doneCount += 1;
      } else if (t.status === 'running' || t.status === 'pending') {
        active += 1;
        if (t.kind === 'upload') activeUp += 1;
        else activeDown += 1;
        if (!primaryTask || (primaryTask.status !== 'running' && t.status === 'running')) {
          primaryTask = t;
        }
        var sz = Number(t.size) || 0;
        var tr = Number(t.transferred) || 0;
        if (sz > 0) {
          activeTotalBytes += sz;
          activeDoneBytes += Math.min(sz, Math.max(0, tr));
          activePctSum += Math.min(100, Math.max(0, (tr / sz) * 100));
        }
        if (t.status === 'running' && t.speed > 0) {
          if (t.kind === 'upload') upSpeed += Number(t.speed) || 0;
          else downSpeed += Number(t.speed) || 0;
        }
      }
    }
    if (el.transferBadge) {
      el.transferBadge.hidden = active === 0;
      if (active > 0) el.transferBadge.textContent = String(active);
    }
    if (el.sidebarTransferMini && el.sidebarTransferText) {
      if (active > 0) {
        el.sidebarTransferMini.hidden = false;
        var spParts = [];
        if (downSpeed > 0) spParts.push('↓ ' + fmtSpeed(downSpeed));
        if (upSpeed > 0) spParts.push('↑ ' + fmtSpeed(upSpeed));
        el.sidebarTransferText.textContent = spParts.length
          ? spParts.join(' · ')
          : ('传输中 ' + active + ' 项');
      } else {
        el.sidebarTransferMini.hidden = true;
      }
    }
    // 压缩包与最新修改之间的实时传输状态胶囊
    if (el.subbarTransferLive) {
      if (active > 0) {
        el.subbarTransferLive.hidden = false;
        var kindLabel = activeDown > 0 && activeUp > 0 ? '传输' : (activeUp > 0 ? '上传' : '下载');
        var nameLabel = (primaryTask && primaryTask.name ? primaryTask.name : '文件')
          + (active > 1 ? (' 等 ' + active + ' 项') : '');
        var pct = activeTotalBytes > 0
          ? Math.min(100, Math.round((activeDoneBytes / activeTotalBytes) * 100))
          : Math.min(100, Math.round(activePctSum / active));
        var totalSp = downSpeed + upSpeed;
        var metaParts = [];
        if (totalSp > 0) metaParts.push(fmtSpeed(totalSp));
        metaParts.push(pct + '%');
        if (doneCount > 0 || active > 1) metaParts.push(doneCount + '/' + (doneCount + active));
        if (el.stlKind) el.stlKind.textContent = kindLabel;
        if (el.stlName) el.stlName.textContent = nameLabel;
        if (el.stlFill) el.stlFill.style.width = pct + '%';
        if (el.stlMeta) el.stlMeta.textContent = metaParts.join(' · ');
        el.subbarTransferLive.title = kindLabel + '中：' + nameLabel + '（' + metaParts.join(' · ') + '），点击查看传输列表';
      } else {
        el.subbarTransferLive.hidden = true;
      }
    }
    ctx.clearInactiveCouponIfNeeded();
  }

  function changeTransferFilter(filter) {
    state.transferFilter = filter;
    state.transferQuery = el.transferQuery ? el.transferQuery.value.trim().toLowerCase() : '';
    runtime.page = 1;
    transferSelected.clear();
    el.tlist.scrollTop = 0;
    updateTransferFilterPills();
    renderTransfers(true);
  }

  function updateTransferFilterPills() {
    if (!el.transferFilters) return;
    Array.prototype.forEach.call(el.transferFilters.querySelectorAll('.pill'), function (b) {
      var on = b.dataset.tfilter === state.transferFilter;
      b.classList.toggle('active', on);
      b.setAttribute('aria-selected', on ? 'true' : 'false');
    });
  }

  var transferRenderTimer = null;
  var transferRenderLastAt = 0;
  var transferRenderPendingForce = false;

  function scheduleRenderTransfers(forceDom) {
    transferRenderPendingForce = transferRenderPendingForce || !!forceDom;
    var sumTotal = (state.transferSummary && typeof state.transferSummary.total === 'number')
      ? state.transferSummary.total
      : 0;
    var queueLen = Math.max((state.transfers || []).length, sumTotal);
    var elapsed = Date.now() - transferRenderLastAt;
    if (queueLen < 100 || (!transferRenderTimer && elapsed >= 180)) {
      var immediateForce = transferRenderPendingForce;
      transferRenderPendingForce = false;
      renderTransfers(immediateForce);
      return;
    }
    if (transferRenderTimer) return;
    var delay = Math.max(20, 180 - elapsed);
    transferRenderTimer = setTimeout(function () {
      transferRenderTimer = null;
      var runForce = transferRenderPendingForce;
      transferRenderPendingForce = false;
      renderTransfers(runForce);
    }, delay);
  }

  function renderTransfers(forceDom) {
    updateClosePolicySummary();
    if (transferRenderTimer) {
      clearTimeout(transferRenderTimer);
      transferRenderTimer = null;
      transferRenderPendingForce = false;
    }
    transferRenderLastAt = Date.now();
    updateTransferBadgesOnly();
    if (!forceDom && state.view !== 'transfers') {
      state.transfersDirty = true;
      return;
    }
    state.transfersDirty = false;
    var list = state.transfers || [];
    var matching = list.filter(matchTransferFilter);
    var pageCount = Math.max(1, Math.ceil(matching.length / TRANSFER_PAGE_SIZE));
    runtime.page = Math.min(runtime.page, pageCount);
    if (el.transferPages) {
      el.transferPages.hidden = pageCount < 2;
      el.transferPageNumber.textContent = runtime.page + ' / ' + pageCount;
      el.btnTransferPrev.disabled = runtime.page === 1;
      el.btnTransferNext.disabled = runtime.page === pageCount;
    }
    syncTransferSelection(matching);
    var offset = (runtime.page - 1) * TRANSFER_PAGE_SIZE;
    var visible = matching.slice(offset, offset + TRANSFER_PAGE_SIZE);

    var oldEmpty = el.tlist.querySelector('.empty');
    if (visible.length && oldEmpty && oldEmpty.parentNode) oldEmpty.parentNode.removeChild(oldEmpty);

    var alive = new Set();
    var cursor = el.tlist.firstChild;
    visible.forEach(function (t) {
      alive.add(t.id);
      var sig = transferRowSig(t);
      var row = transferMap.get(t.id);
      if (!row) {
        row = createTransferRow(t);
        transferMap.set(t.id, row);
        transferSigs.set(t.id, sig);
      } else if (transferSigs.get(t.id) !== sig) {
        updateTransferRow(row, t);
        transferSigs.set(t.id, sig);
      }
      row._refs.select.checked = transferSelected.has(t.id);
      if (row === cursor) cursor = cursor.nextSibling;
      else el.tlist.insertBefore(row, cursor);
    });
    transferMap.forEach(function (row, id) {
      if (!alive.has(id)) {
        if (row.parentNode) row.parentNode.removeChild(row);
        transferMap.delete(id);
        transferSigs.delete(id);
      }
    });

    var sum = state.transferSummary;
    var totalCount = list.length;
    var active = 0, paused = 0, failed = 0, finished = 0, downSpeed = 0, upSpeed = 0;
    if (sum && typeof sum === 'object' && typeof sum.active === 'number') {
      totalCount = Number(sum.total) || list.length;
      active = Number(sum.active) || 0;
      paused = Number(sum.paused) || 0;
      failed = Number(sum.failed) || 0;
      finished = Number(sum.finished) || 0;
      downSpeed = Number(sum.downSpeed) || 0;
      upSpeed = Number(sum.upSpeed) || 0;
    } else {
      for (var i = 0; i < list.length; i++) {
        var st = list[i].status;
        if (st === 'running' || st === 'pending') {
          active += 1;
          if (st === 'running' && list[i].speed > 0) {
            if (list[i].kind === 'upload') upSpeed += Number(list[i].speed) || 0;
            else downSpeed += Number(list[i].speed) || 0;
          }
        } else if (st === 'paused') {
          paused += 1;
        } else if (st === 'error') {
          failed += 1;
        } else if (st === 'done' || st === 'canceled') {
          finished += 1;
        }
      }
    }

    el.transfersSummary.textContent = totalCount
      ? ('共 ' + totalCount + ' 个任务'
        + (active ? '，进行中 ' + active + ' 个' : '')
        + (paused ? '，已暂停 ' + paused + ' 个' : '')
        + (failed ? '，失败 ' + failed + ' 个' : '')
        + (finished ? '，已结束 ' + finished + ' 个' : ''))
      : '';
    if (el.transferMetricActive) el.transferMetricActive.textContent = String(active);
    if (el.transferMetricPaused) el.transferMetricPaused.textContent = String(paused);
    if (el.transferMetricFinished) el.transferMetricFinished.textContent = String(finished);
    if (el.transferMetricFailed) el.transferMetricFailed.textContent = String(failed);

    if (el.btnPauseAll) el.btnPauseAll.hidden = active === 0;
    if (el.btnResumeAll) el.btnResumeAll.hidden = paused === 0;
    if (el.btnRetryFailed) el.btnRetryFailed.hidden = failed === 0;
    if (el.transferSpeedStrip && el.transferSpeedText) {
      var speeds = [];
      if (downSpeed > 0) speeds.push('下载 ' + fmtSpeed(downSpeed));
      if (upSpeed > 0) speeds.push('上传 ' + fmtSpeed(upSpeed));
      el.transferSpeedStrip.hidden = speeds.length === 0;
      if (speeds.length) el.transferSpeedText.textContent = speeds.join('  ·  ');
    }

    if (!visible.length) {
      var filtered = !!state.transferQuery || state.transferFilter !== 'all';
      if (oldEmpty && oldEmpty.dataset.filtered !== String(filtered)) oldEmpty.remove();
      if (!el.tlist.querySelector('.empty')) {
        var box = h('div', 'empty');
        box.appendChild(icon('transfer', 'empty-ic'));
        box.dataset.filtered = String(filtered);
        box.appendChild(h('div', 'empty-title', filtered ? '当前筛选下没有任务' : '暂无传输任务'));
        box.appendChild(h('div', 'empty-sub', filtered ? '试试其他名称或状态' : '上传或下载文件后，任务会显示在这里。'));
        var action = h('button', 'btn btn-sm', filtered ? '清空筛选' : '浏览文件');
        action.type = 'button';
        action.addEventListener('click', function () {
          if (!filtered) return setView('files');
          if (el.transferQuery) el.transferQuery.value = '';
          changeTransferFilter('all');
        });
        box.appendChild(action);
        el.tlist.appendChild(box);
      }
    }
  }

  function syncTransferSelection(matching) {
    if (!el.transferSelection || !API.has('transfer', 'remove')) return;
    if (transferSelected.size) {
      var eligible = new Set();
      for (var i = 0; i < matching.length; i++) {
        if (canRemoveTransfer(matching[i])) eligible.add(matching[i].id);
      }
      transferSelected.forEach(function (id) { if (!eligible.has(id)) transferSelected.delete(id); });
    }
    var selectableCount = 0;
    var checkedCount = 0;
    for (var j = 0; j < matching.length; j++) {
      var task = matching[j];
      if (!canRemoveTransfer(task)) continue;
      selectableCount += 1;
      if (transferSelected.has(task.id)) checkedCount += 1;
    }
    el.transferSelection.hidden = !selectableCount && !transferSelected.size;
    el.transferSelectAll.disabled = !selectableCount;
    el.transferSelectAll.checked = !!selectableCount && checkedCount === selectableCount;
    el.transferSelectAll.indeterminate = checkedCount > 0 && checkedCount < selectableCount;
    el.btnTransferRemove.disabled = !transferSelected.size;
    el.btnTransferRemove.textContent = transferSelected.size
      ? '移除选中任务 (' + transferSelected.size + ')' : '移除选中任务';
  }

  function receiveTransferRows(rows, full, summary) {
    if (full) runtime.cache.clear();
    rows.forEach(function (task) { if (task && task.id) runtime.cache.set(task.id, task); });
    state.transfers = Array.from(runtime.cache.values());
    state.transfersLoaded = true;
    state.transferSummary = (summary && typeof summary === 'object') ? summary : null;
    handleTransferCompletionRefresh(state.transfers);
    scheduleRenderTransfers(state.view === 'transfers');
  }

  function resetTransferView() {
    runtime.seq += 1;
    runtime.revision = null;
    runtime.cache.clear();
    transferSelected.clear();
    runtime.page = 1;
    state.transfers = [];
    state.transfersLoaded = false;
    state.transferSummary = null;
    renderTransfers(true);
  }

  async function refreshTransfers() {
    if (runtime.refresh) {
      runtime.refreshAgain = true;
      return runtime.refresh;
    }
    runtime.refresh = (async function () {
      do {
        runtime.refreshAgain = false;
        var seq = runtime.seq;
        try {
          if (runtime.syncSupported && API.has('transfer', 'sync')) {
            try {
              var batch = await API.transfer.sync(runtime.revision === null ? {} : { after: runtime.revision });
              if (seq !== runtime.seq) continue;
              if (batch && Number.isSafeInteger(batch.revision)) {
                runtime.revision = batch.revision;
                if (Array.isArray(batch.tasks)) receiveTransferRows(batch.tasks, batch.full === true, batch.summary);
                else if (batch.summary && typeof batch.summary === 'object') {
                  state.transferSummary = batch.summary;
                }
                continue;
              }
              runtime.syncSupported = false;
            } catch (err) {
              if (!err || !['INVALID_ARG', 'UNAVAILABLE'].includes(err.code)) throw err;
              runtime.syncSupported = false;
            }
          }
          var list = await API.transfer.list();
          if (seq === runtime.seq) receiveTransferRows(Array.isArray(list) ? list : [], true);
        } catch (err) {
          if (API.injected && (!err || err.code !== 'WEB_ACCESS')) reportError(err, '读取传输列表失败');
        }
      } while (runtime.refreshAgain);
    })();
    try { await runtime.refresh; }
    finally { runtime.refresh = null; }
  }

  async function onTransferBatch(kind) {
    try {
      if (kind === 'pauseAll') {
        if (API.has('transfer', 'pauseAll')) await API.transfer.pauseAll();
        else {
          var running = (state.transfers || []).filter(function (t) { return t.status === 'running' || t.status === 'pending'; });
          for (var i = 0; i < running.length; i++) await API.transfer.pause(running[i].id);
        }
        toast('info', '已暂停全部进行中的任务');
      } else if (kind === 'resumeAll') {
        var paused = (state.transfers || []).filter(function (t) { return t.status === 'paused'; });
        var pausedCount = paused.length;
        var resumedCount = null;
        if (API.has('transfer', 'resumeAll')) {
          var rRes = await API.transfer.resumeAll();
          resumedCount = rRes && typeof rRes.resumed === 'number'
            ? rRes.resumed
            : (rRes && typeof rRes.count === 'number' ? rRes.count : null);
        } else {
          resumedCount = 0;
          for (var j = 0; j < paused.length; j++) { await API.transfer.resume(paused[j].id); resumedCount += 1; }
        }
        if (resumedCount === 0 && pausedCount > 0) {
          toast('warn', '没有可恢复的任务（旧登录会话创建的任务无法在重新登录后直接继续，请移除后重新创建）');
        } else if (resumedCount !== null && resumedCount > 0 && resumedCount < pausedCount) {
          toast('warn', '已继续 ' + resumedCount + ' 个任务，另有 ' + (pausedCount - resumedCount) + ' 个旧登录会话任务无法继续');
        } else {
          toast('ok', '已继续全部暂停任务');
        }
      } else if (kind === 'retryFailed') {
        var errs = (state.transfers || []).filter(function (t) { return t.status === 'error'; });
        var errsCount = errs.length;
        var retriedCount = null;
        if (API.has('transfer', 'retryFailed')) {
          var rfRes = await API.transfer.retryFailed();
          retriedCount = rfRes && typeof rfRes.retried === 'number'
            ? rfRes.retried
            : (rfRes && typeof rfRes.count === 'number' ? rfRes.count : null);
        } else {
          retriedCount = 0;
          for (var k = 0; k < errs.length; k++) { await API.transfer.retry(errs[k].id); retriedCount += 1; }
        }
        if (retriedCount === 0 && errsCount > 0) {
          toast('warn', '没有可重试的任务（旧登录会话或限制免转存的任务无法直接重试）');
        } else if (retriedCount !== null && retriedCount > 0 && retriedCount < errsCount) {
          toast('warn', '已重新提交 ' + retriedCount + ' 个任务，另有 ' + (errsCount - retriedCount) + ' 个任务无法直接重试');
        } else {
          toast('ok', '已重新提交失败任务');
        }
      }
      refreshTransfers();
    } catch (err) {
      reportError(err, '批量操作失败');
    }
  }

  async function onTransferAction(id, act) {
    var t = (state.transfers || []).filter(function (x) { return x.id === id; })[0];
    try {
      if (act === 'pause') { await API.transfer.pause(id); toast('info', '已暂停'); }
      else if (act === 'resume') { await API.transfer.resume(id); toast('info', '已继续'); }
      else if (act === 'retry') { await API.transfer.retry(id); toast('info', '已开始重试'); }
      else if (act === 'cancel') { await API.transfer.cancel(id); toast('info', '已取消'); }
      else if (act === 'clear') {
        var cleared = await API.transfer.clear([id]);
        if (cleared && Number(cleared.removed) > 0) shareTaskOrigin.delete(String(id));
        else if (cleared && (Number(cleared.skipped) || Number(cleared.cleanupFailed))) {
          toast('warn', '任务记录未移除，请稍后重试');
        }
      } else if (act === 'saveShare') {
        var origin = shareTaskOrigin.get(String(id)) || (t && t.sharePwdId ? { url: 'https://pan.quark.cn/s/' + t.sharePwdId, passcode: '' } : null);
        if (!origin) {
          toast('warn', '该分享来源已不在当前会话中，请重新打开「导入外链」转存');
          return;
        }
        openShareImportModal({ text: origin.url, passcode: origin.passcode, autoResolve: true });
        return;
      } else if (act === 'locateCloud') {
        if (t && t.pdirFid) {
          setView('files');
          navigate(String(t.pdirFid), t.targetName || '目录');
          return;
        }
      } else if (act === 'open') {
        var done = false;
        if (API.has('transfer', 'openItem')) {
          try {
            var r = await API.transfer.openItem(id);
            done = r !== false;
          } catch (e) {
            if (isWebRuntime()) { reportError(e, '无法保存到本机'); return; }
            done = false;
          }
        }
        if (!done && !isWebRuntime()) {
          var p = t && (t.localDir || t.localPath);
          if (p) { await API.dialog.showInFolder(p); }
          else { toast('warn', '该任务没有可定位的本地路径'); }
        }
      }
      refreshTransfers();
    } catch (err) {
      reportError(err, '操作失败');
    }
  }

  async function chunkedTransferIds(ids, fn) {
    var chunkSize = isWebRuntime() ? 5000 : ids.length;
    for (var offset = 0; offset < ids.length; offset += chunkSize) {
      var batch = ids.slice(offset, offset + chunkSize);
      await fn(batch);
    }
  }

  async function removeSelectedTransfers() {
    var ids = Array.from(transferSelected);
    if (!ids.length) return;
    var ok = await confirmDialog({
      title: '移除选中的传输任务',
      message: '从列表移除 ' + ids.length + ' 个任务？',
      detail: '暂停任务移除后无法从现有进度继续。只清理应用创建的临时文件，保留已下载文件、上传源文件及云端文件。',
      confirmText: '移除任务'
    });
    if (!ok) return;
    try {
      var result = { removed: 0, skipped: 0, cleanupFailed: 0 };
      await chunkedTransferIds(ids, async function (batch) {
        var response = await API.transfer.remove(batch);
        if (!response || !Number.isInteger(response.removed)) {
          throw { code: 'UNAVAILABLE', message: '当前版本暂不支持移除选中任务' };
        }
        result.removed += response.removed;
        result.skipped += Number(response.skipped) || 0;
        result.cleanupFailed += Number(response.cleanupFailed) || 0;
      });
      await refreshTransfers();
      var liveIds = new Set((state.transfers || []).map(function (task) { return String(task.id); }));
      ids.forEach(function (id) {
        if (!liveIds.has(String(id))) {
          transferSelected.delete(id);
          shareTaskOrigin.delete(String(id));
        }
      });
      renderTransfers(true);
      var notices = ['已移除 ' + result.removed + ' 个任务'];
      if (result.skipped) notices.push('跳过 ' + result.skipped + ' 个已变化的任务');
      if (result.cleanupFailed) notices.push(result.cleanupFailed + ' 个任务的临时文件未清理');
      toast(result.skipped || result.cleanupFailed ? 'warn' : 'ok', notices.join('，'));
    } catch (err) {
      if (result.removed) toast('warn', '已移除 ' + result.removed + ' 个任务，其余可重试');
      reportError(err, '移除任务失败');
      refreshTransfers();
    }
  }

  async function clearFinished() {
    var ids = (state.transfers || []).filter(function (t) {
      return t.status === 'done' || t.status === 'canceled' || t.status === 'error';
    }).map(function (t) { return t.id; });
    if (!ids.length) { toast('info', '没有已结束的任务需要清除'); return; }
    var ok = await confirmDialog({
      title: '清除传输记录',
      message: '将从列表中移除 ' + ids.length + ' 个已结束（含失败/已取消）的任务记录。',
      detail: '仅清除记录，不会删除已下载的本地文件或云盘文件。',
      confirmText: '清除'
    });
    if (!ok) return;
    var cleared = 0;
    var cleanupFailed = 0;
    try {
      await chunkedTransferIds(ids, async function (batch) {
        var response = await API.transfer.clear(batch);
        if (!response || !Number.isInteger(response.removed)) {
          throw { code: 'UNAVAILABLE', message: '当前版本未返回任务清理结果' };
        }
        cleared += response.removed;
        cleanupFailed += Number(response.cleanupFailed) || 0;
      });
      await refreshTransfers();
      var liveIds = new Set((state.transfers || []).map(function (task) { return String(task.id); }));
      ids.forEach(function (id) {
        if (!liveIds.has(String(id))) shareTaskOrigin.delete(String(id));
      });
      toast(cleanupFailed ? 'warn' : 'ok', cleanupFailed
        ? '已清除 ' + cleared + ' 条记录，' + cleanupFailed + ' 个任务的临时文件未清理'
        : '已清除 ' + cleared + ' 条记录');
    } catch (err) {
      if (cleared) toast('warn', '已清除 ' + cleared + ' 条记录，其余可重试');
      reportError(err, '清除记录失败');
      refreshTransfers();
    }
  }

  /* ================================================================== *
   * Agent 接入（设置页卡片）
   *
   * 设计约束：
   *  - 只做「启停 / 授权范围 / 操作记录 / MCP 配置」，不做聊天窗口；
   *  - 状态里只展示路径与计数，**绝不展示 token、Cookie 或凭据文件内容**；
   *  - 目录名与 fid 来自网盘，属不可信数据：一律用 textContent / createElement 渲染，
   *    不用 innerHTML 拼接；
   *  - 桥接层未注入或后端命令未接线时整块面板只显示提示，不发任何调用、不抛异常。
   * ================================================================== */

  /* ================================================================== *
   * 设置
   * ================================================================== */


    function moveTransferPage(delta) { runtime.page += delta; }
    function invalidateTransferStream() { runtime.seq += 1; runtime.revision = null; }
    function revisionNeedsRefresh(revision) { return revision !== runtime.revision; }

    return {
      canRemoveTransfer: canRemoveTransfer,
      matchTransferFilter: matchTransferFilter,
      updateTransferBadgesOnly: updateTransferBadgesOnly,
      changeTransferFilter: changeTransferFilter,
      updateTransferFilterPills: updateTransferFilterPills,
      scheduleRenderTransfers: scheduleRenderTransfers,
      renderTransfers: renderTransfers,
      receiveTransferRows: receiveTransferRows,
      resetTransferView: resetTransferView,
      refreshTransfers: refreshTransfers,
      onTransferBatch: onTransferBatch,
      onTransferAction: onTransferAction,
      removeSelectedTransfers: removeSelectedTransfers,
      clearFinished: clearFinished,
      syncTransferSelection: syncTransferSelection,
      moveTransferPage: moveTransferPage,
      invalidateTransferStream: invalidateTransferStream,
      revisionNeedsRefresh: revisionNeedsRefresh
    };
  }
};
