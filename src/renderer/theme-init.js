(function () {
  'use strict';

  var preference = 'system';
  try {
    var cached = localStorage.getItem('qk-theme');
    if (cached === 'light' || cached === 'dark' || cached === 'system') preference = cached;
  } catch (_) {}

  var systemDark = false;
  try {
    systemDark = typeof window.matchMedia === 'function'
      && window.matchMedia('(prefers-color-scheme: dark)').matches;
  } catch (_) {}

  var resolved = preference === 'system' ? (systemDark ? 'dark' : 'light') : preference;
  document.documentElement.setAttribute('data-theme', resolved);
  document.documentElement.setAttribute('data-theme-preference', preference);
})();
