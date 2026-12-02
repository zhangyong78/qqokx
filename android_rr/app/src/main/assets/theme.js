(() => {
  'use strict';
  const key = 'qqokx-theme';
  const select = document.getElementById('themePreference');
  const saved = localStorage.getItem(key);
  const initial = saved === 'light' ? 'light' : 'dark';

  function apply(theme) {
    const value = theme === 'light' ? 'light' : 'dark';
    document.documentElement.dataset.theme = value;
    if (select) select.value = value;
    window.dispatchEvent(new CustomEvent('qqokx-theme-change', { detail: value }));
  }

  apply(initial);
  select?.addEventListener('change', () => {
    const value = select.value === 'light' ? 'light' : 'dark';
    localStorage.setItem(key, value);
    apply(value);
  });
})();
