'use strict';

window.QDLSettingsCenter = {
  create: function (ctx) {
    var API = ctx.API;
    var state = ctx.state;
    var el = ctx.el;
    var $ = ctx.$;
    var activeSettingsSection = 'storage';
    var settingsNavReady = false;
    var deferredSettingsPanels = new Map();
    var deferredFeedbackNodes = null;
    var applyAskDownloadDir = ctx.applyAskDownloadDir;
    var updatePerfWarning = ctx.updatePerfWarning;
    var applyTheme = ctx.applyTheme;
    var applyAiBeta = ctx.applyAiBeta;
    var renderFeatureSettings = ctx.renderFeatureSettings;
    var renderHubSettings = ctx.renderHubSettings;
    var renderFeedbackView = ctx.renderFeedbackView;
    var renderAppVersion = ctx.renderAppVersion;
    var renderSettingsAccountHint = ctx.renderSettingsAccountHint;
    var acceptSettings = ctx.acceptSettings;
    var reportError = ctx.reportError;
    var toast = ctx.toast;

  function settingsNavButtons() {
    return el.settingsNavList
      ? Array.prototype.slice.call(el.settingsNavList.querySelectorAll('[data-settings-section]'))
      : [];
  }

  function selectSettingsSection(section, options) {
    options = options || {};
    var buttons = settingsNavButtons();
    if (!buttons.length) return;
    var target = buttons.find(function (button) {
      return button.dataset.settingsSection === section && !button.hidden;
    }) || buttons.find(function (button) { return !button.hidden; });
    if (!target) return;
    activeSettingsSection = target.dataset.settingsSection;
    mountSettingsPanel(activeSettingsSection);
    buttons.forEach(function (button) {
      var on = button === target;
      button.classList.toggle('active', on);
      button.setAttribute('aria-selected', on ? 'true' : 'false');
      button.tabIndex = on ? 0 : -1;
    });
    if (el.settingsNavList && el.settingsNavList.scrollWidth > el.settingsNavList.clientWidth) {
      var navRect = el.settingsNavList.getBoundingClientRect();
      var targetRect = target.getBoundingClientRect();
      if (targetRect.left < navRect.left) {
        el.settingsNavList.scrollLeft -= navRect.left - targetRect.left + 8;
      } else if (targetRect.right > navRect.right) {
        el.settingsNavList.scrollLeft += targetRect.right - navRect.right + 8;
      }
      updateSettingsNavArrows();
    }
    var panels = el.viewSettings
      ? Array.prototype.slice.call(el.viewSettings.querySelectorAll('[data-settings-panel]'))
      : [];
    panels.forEach(function (panel) {
      panel.hidden = panel.dataset.settingsPanel !== activeSettingsSection;
    });
    if (!(el.settingsSearch && el.settingsSearch.value)) {
      deferUnusedSettingsPanels(activeSettingsSection);
    }
    if (!options.keepScroll && el.settingsContentPane) el.settingsContentPane.scrollTop = 0;
    if (options.focusButton) target.focus({ preventScroll: true });
  }

  function settingsPanelForSection(section) {
    if (!el.viewSettings) return null;
    return Array.from(el.viewSettings.querySelectorAll('[data-settings-panel]')).find(function (panel) {
      return panel.dataset.settingsPanel === section;
    }) || null;
  }

  function mountSettingsPanel(section) {
    var panel = settingsPanelForSection(section);
    if (!panel) return;
    var nodes = deferredSettingsPanels.get(panel);
    if (!nodes) return;
    deferredSettingsPanels.delete(panel);
    nodes.forEach(function (node) { panel.appendChild(node); });
    if (typeof ctx.renderProfileLocation === 'function') ctx.renderProfileLocation();
  }

  function mountAllSettingsPanels() {
    Array.from(deferredSettingsPanels.keys()).forEach(function (panel) {
      var nodes = deferredSettingsPanels.get(panel);
      deferredSettingsPanels.delete(panel);
      nodes.forEach(function (node) { panel.appendChild(node); });
    });
    if (typeof ctx.renderProfileLocation === 'function') ctx.renderProfileLocation();
  }

  function deferUnusedSettingsPanels(activeSection) {
    if (!el.viewSettings) return;
    Array.from(el.viewSettings.querySelectorAll('[data-settings-panel]')).forEach(function (panel) {
      if (panel.dataset.settingsPanel === 'services'
          || panel.dataset.settingsPanel === activeSection
          || deferredSettingsPanels.has(panel)) return;
      var nodes = Array.from(panel.childNodes);
      if (!nodes.length) return;
      deferredSettingsPanels.set(panel, nodes);
      nodes.forEach(function (node) { panel.removeChild(node); });
    });
  }

  function deferFeedbackView() {
    if (!el.viewFeedback || deferredFeedbackNodes) return;
    deferredFeedbackNodes = Array.from(el.viewFeedback.childNodes);
    deferredFeedbackNodes.forEach(function (node) { el.viewFeedback.removeChild(node); });
  }

  function mountFeedbackView() {
    if (!el.viewFeedback || !deferredFeedbackNodes) return;
    var nodes = deferredFeedbackNodes;
    deferredFeedbackNodes = null;
    nodes.forEach(function (node) { el.viewFeedback.appendChild(node); });
  }

  function updateSettingsNavArrows() {
    if (!el.settingsNavList) return;
    var max = Math.max(0, el.settingsNavList.scrollWidth - el.settingsNavList.clientWidth);
    if (el.settingsNavPrev) el.settingsNavPrev.disabled = el.settingsNavList.scrollLeft <= 2;
    if (el.settingsNavNext) el.settingsNavNext.disabled = el.settingsNavList.scrollLeft >= max - 2;
  }

  function hiddenWithinPanel(node, panel) {
    var current = node;
    while (current && current !== panel) {
      if (current.hidden) return true;
      current = current.parentElement;
    }
    return false;
  }

  function clearSettingsSearchFilters() {
    if (!el.viewSettings) return;
    Array.prototype.forEach.call(el.viewSettings.querySelectorAll('.settings-row-filtered'), function (node) {
      node.classList.remove('settings-row-filtered');
    });
    Array.prototype.forEach.call(el.viewSettings.querySelectorAll('.settings-card-filtered'), function (node) {
      node.classList.remove('settings-card-filtered');
    });
    Array.prototype.forEach.call(el.viewSettings.querySelectorAll('.settings-panel-no-match'), function (node) {
      node.classList.remove('settings-panel-no-match');
    });
  }

  function filterSettingsNavigation(query) {
    if (!el.settingsNavList) return;
    var needle = String(query || '').trim().toLowerCase();
    var visibleCategories = 0;
    var matchedRows = 0;
    if (needle) mountAllSettingsPanels();
    if (!needle) {
      clearSettingsSearchFilters();
      deferUnusedSettingsPanels(activeSettingsSection);
    }
    settingsNavButtons().forEach(function (button) {
      var panel = $(button.getAttribute('aria-controls'));
      if (!panel) return;
      var panelTitle = panel.querySelector('.settings-panel-head h2');
      var categoryMatch = !needle
        || (button.textContent + ' ' + (panelTitle ? panelTitle.textContent : ''))
          .replace(/\s+/g, ' ').toLowerCase().indexOf(needle) >= 0;
      var panelMatched = categoryMatch;
      Array.prototype.forEach.call(panel.querySelectorAll('.setcard'), function (card) {
        var rows = Array.prototype.slice.call(card.querySelectorAll('.setrow'));
        var heading = card.querySelector('h3');
        var cardAvailable = !hiddenWithinPanel(card, panel);
        var cardMatch = cardAvailable
          && (!needle || (heading && heading.textContent.toLowerCase().indexOf(needle) >= 0));
        var cardRows = 0;
        rows.forEach(function (row) {
          var rowText = String(row.textContent || '').replace(/\s+/g, ' ').toLowerCase();
          row._settingsSearchText = rowText;
          var rowMatch = categoryMatch || cardMatch || rowText.indexOf(needle) >= 0;
          var available = !hiddenWithinPanel(row, panel);
          row.classList.toggle('settings-row-filtered', !!needle && !rowMatch);
          if (rowMatch && available) cardRows += 1;
        });
        var showCard = cardAvailable && (categoryMatch || cardMatch || cardRows > 0);
        card.classList.toggle('settings-card-filtered', !!needle && !showCard);
        if (showCard) panelMatched = true;
        if (cardRows) matchedRows += cardRows;
      });
      panel.classList.toggle('settings-panel-no-match', !!needle && !panelMatched);
      button.hidden = !!needle && !panelMatched;
      if (!button.hidden) visibleCategories += 1;
    });
    if (el.settingsSearchSummary) {
      el.settingsSearchSummary.hidden = !needle;
      el.settingsSearchSummary.textContent = needle
        ? (matchedRows ? ('找到 ' + matchedRows + ' 项设置 · ' + visibleCategories + ' 个分类') : '没有找到匹配的设置')
        : '';
    }
    if (el.settingsNavEmpty) el.settingsNavEmpty.hidden = visibleCategories !== 0;
    var active = settingsNavButtons().find(function (button) {
      return button.dataset.settingsSection === activeSettingsSection;
    });
    if ((!active || active.hidden) && visibleCategories) {
      var first = settingsNavButtons().find(function (button) { return !button.hidden; });
      if (first) selectSettingsSection(first.dataset.settingsSection);
    }
    updateSettingsNavArrows();
  }

  function initSettingsNavigation() {
    if (settingsNavReady || !el.settingsNavList) return;
    settingsNavReady = true;
    mountAllSettingsPanels();
    settingsNavButtons().forEach(function (button) {
      var panel = $(button.getAttribute('aria-controls'));
      if (!panel) return;
      Array.prototype.forEach.call(panel.querySelectorAll('.setrow'), function (row) {
        row._settingsSearchText = row.textContent.replace(/\s+/g, ' ').toLowerCase();
      });
    });
    selectSettingsSection(activeSettingsSection, { keepScroll: true });
    updateSettingsNavArrows();
  }

  function openSettingsSection(section) {
    initSettingsNavigation();
    if (el.settingsSearch && el.settingsSearch.value) {
      el.settingsSearch.value = '';
      filterSettingsNavigation('');
    }
    selectSettingsSection(section);
  }

  function updateSettingsServicesEmpty() {
    if (!el.settingsServicesEmpty) return;
    var hasAgent = el.agentCard && !el.agentCard.hidden;
    var hasHub = el.hubCard && !el.hubCard.hidden;
    el.settingsServicesEmpty.hidden = hasAgent || hasHub;
    if (el.settingsSearch && el.settingsSearch.value) {
      filterSettingsNavigation(el.settingsSearch.value);
    }
  }

  function updateClosePolicySummary() {
    if (!el.closeSummary || !el.closeWarning || !el.closeWarningText) return;
    if (typeof ctx.isWebRuntime === 'function' && ctx.isWebRuntime()) {
      el.closeSummary.textContent = 'Web 端关闭窗口由浏览器控制，不提供系统托盘或后台常驻。';
      el.closeWarning.hidden = true;
      el.closeWarningText.textContent = '';
      return;
    }
    var savedAction = state.settings.closeAction || 'ask';
    var trayAvailable = !state.appInfo || state.appInfo.trayAvailable !== false;
    var action = !trayAvailable ? 'quit' : savedAction;
    var savedLabel = savedAction === 'tray' ? '保留在托盘' : (savedAction === 'quit' ? '退出' : '每次询问');
    var summary = action === 'tray'
      ? '当前策略：点击 X 直接保留在系统托盘，不再询问。'
      : action === 'quit'
        ? '当前策略：点击 X 直接退出应用，不再询问。'
        : '当前策略：每次点击 X 都询问退出还是保留在托盘。';
    if (!trayAvailable) {
      summary += '（系统托盘不可用；已保存偏好：' + savedLabel + '）';
    }
    el.closeSummary.textContent = summary;
    var warnings = [];
    var active = (state.transfers || []).filter(function (task) {
      return task && (task.status === 'running' || task.status === 'pending');
    }).length;
    if (!trayAvailable) {
      warnings.push('系统托盘当前不可用；已保存的“' + savedLabel + '”偏好不会被改写，实际关闭行为为退出。');
    } else if (action === 'tray' && !state.settings.releaseWebViewInBackground) {
      warnings.push('保留在托盘不会释放 WebView 内存；如需释放，请同时开启“后台释放界面内存”。');
    }
    if (action === 'quit' && active > 0) {
      warnings.push('当前有 ' + active + ' 个传输任务；直接退出会先暂停任务并保存检查点。');
    }
    el.closeWarning.hidden = warnings.length === 0;
    el.closeWarningText.textContent = warnings.join(' ');
  }

  function renderSettings() {
    var webRuntime = typeof ctx.isWebRuntime === 'function' && ctx.isWebRuntime();
    el.dlDir.value = state.settings.downloadDir || '';
    el.dlDir.placeholder = state.settings.downloadDir ? '' : '尚未设置（首次下载时会提示选择）';
    applyAskDownloadDir(state.settings.askDownloadDir);
    el.upConc.value = state.settings.uploadConcurrency;
    el.downConc.value = state.settings.downloadConcurrency;
    if (el.downSegments) el.downSegments.value = state.settings.downloadSegments;
    if (el.releaseWebView) {
      el.releaseWebView.checked = !!state.settings.releaseWebViewInBackground;
      el.releaseWebView.disabled = webRuntime;
      var releaseRow = el.releaseWebView.closest ? el.releaseWebView.closest('.setrow') : null;
      if (releaseRow) releaseRow.hidden = webRuntime;
    }
    if (el.closeAction) {
      el.closeAction.value = state.settings.closeAction || 'ask';
      el.closeAction.disabled = webRuntime;
      var closeRow = el.closeAction.closest ? el.closeAction.closest('.setrow') : null;
      if (closeRow) closeRow.hidden = webRuntime;
    }
    updateClosePolicySummary();
    if (el.upPart) el.upPart.value = state.settings.uploadPartConcurrency;
    if (el.metadataTimeout) el.metadataTimeout.value = state.settings.backgroundMetadataTimeoutSeconds;
    updatePerfWarning();
    applyTheme(state.settings.theme);
    applyAiBeta(state.settings.aiBetaEnabled);
    renderFeatureSettings();
    renderHubSettings();
    renderFeedbackView();
    renderAppVersion();
    renderSettingsAccountHint();
  }

  async function saveSettings(patch) {
    try {
      var s = await API.settings.set(patch);
      acceptSettings(s);
      return true;
    } catch (err) {
      renderSettings();
      reportError(err, '保存设置失败');
      return false;
    }
  }

  async function pickDownloadDir() {
    try {
      var dir = await API.dialog.saveDir(state.settings.downloadDir || undefined);
      if (!dir) return;
      if (await saveSettings({ downloadDir: dir })) toast('info', '下载目录已更新');
    } catch (err) {
      reportError(err, '选择目录失败');
    }
  }

  /* ================================================================== *
   * 视图切换
   * ================================================================== */

  /* ================================================================== *
   * 可选作者服务器（在线更新直链 / 脱敏性能日志 / 应用内反馈）
   *
   * 隐私硬约定：
   *  - 正式版默认关闭作者服务器连接，官方 Beta 固定启用脱敏遥测；
   *  - 开启后仅在 X25519+AES-256-GCM 端到端加密下上传经脱敏的非敏感摘要；
   *  - 更新清单经 Ed25519 验签，直链下载包经 SHA-256 校验后才落盘。
   * ================================================================== */


    return {
      settingsNavButtons: settingsNavButtons,
      selectSettingsSection: selectSettingsSection,
      deferUnusedSettingsPanels: deferUnusedSettingsPanels,
      deferFeedbackView: deferFeedbackView,
      mountFeedbackView: mountFeedbackView,
      updateSettingsNavArrows: updateSettingsNavArrows,
      filterSettingsNavigation: filterSettingsNavigation,
      initSettingsNavigation: initSettingsNavigation,
      openSettingsSection: openSettingsSection,
      updateSettingsServicesEmpty: updateSettingsServicesEmpty,
      updateClosePolicySummary: updateClosePolicySummary,
      renderSettings: renderSettings,
      saveSettings: saveSettings,
      pickDownloadDir: pickDownloadDir
    };
  }
};
