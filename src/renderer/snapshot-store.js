'use strict';

/**
 * Bounded, account-scoped directory metadata snapshots used only to paint the
 * last known directory while the real listing refreshes.
 */
(function (global) {
  var KEY = 'qdl-directory-snapshots-v1';
  var MAX_DIRECTORIES = 4;
  var MAX_ITEMS = 300;

  function scope(account) {
    var value = account || {};
    return {
      accountId: value.userId ? String(value.userId) : '',
      sessionGeneration: value.sessionGeneration == null ? '' : String(value.sessionGeneration)
    };
  }

  function read(storage) {
    try {
      var raw = storage.getItem(KEY);
      if (!raw) return [];
      var parsed = JSON.parse(raw);
      return Array.isArray(parsed) ? parsed : [];
    } catch (_) {
      try { storage.removeItem(KEY); } catch (_) {}
      return [];
    }
  }

  function clear(storage) {
    try { storage.removeItem(KEY); } catch (_) {}
  }

  function sameScope(entry, accountScope) {
    return entry && entry.accountId === accountScope.accountId &&
      String(entry.sessionGeneration || '') === accountScope.sessionGeneration;
  }

  function save(storage, account, fid, snapshot) {
    try {
      var accountScope = scope(account);
      var entries = read(storage).filter(function (entry) {
        return sameScope(entry, accountScope) && String(entry.fid) !== String(fid);
      });
      var next = Object.assign({}, snapshot, {
        accountId: accountScope.accountId,
        sessionGeneration: accountScope.sessionGeneration,
        fid: String(fid),
        savedAt: Date.now(),
        items: (Array.isArray(snapshot.items) ? snapshot.items : []).slice(0, MAX_ITEMS)
      });
      entries.unshift(next);
      entries = entries.slice(0, MAX_DIRECTORIES);
      storage.setItem(KEY, JSON.stringify(entries));
      return true;
    } catch (_) {
      return false;
    }
  }

  function find(storage, account, fid) {
    var accountScope = scope(account);
    return read(storage).find(function (entry) {
      return sameScope(entry, accountScope) && String(entry.fid) === String(fid);
    }) || null;
  }

  global.QDLSnapshotStore = {
    key: KEY,
    maxDirectories: MAX_DIRECTORIES,
    maxItems: MAX_ITEMS,
    scope: scope,
    read: read,
    clear: clear,
    save: save,
    find: find
  };
})(window);
