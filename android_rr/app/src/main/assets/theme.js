(() => {
  'use strict';
  const key='qqokx-theme', button=document.getElementById('themeToggle');
  const saved=localStorage.getItem(key);
  function apply(theme){
    const value=theme==='light'?'light':'dark';
    document.documentElement.dataset.theme=value;
    if(button){button.textContent=value==='light'?'🌙':'☀️';button.setAttribute('aria-label',value==='light'?'切换到深色主题':'切换到浅色主题');button.setAttribute('aria-pressed',String(value==='light'));}
    window.dispatchEvent(new CustomEvent('qqokx-theme-change',{detail:value}));
  }
  apply(saved==='light'?'light':'dark');
  button?.addEventListener('click',()=>{const value=document.documentElement.dataset.theme==='light'?'dark':'light';localStorage.setItem(key,value);apply(value);});
})();
