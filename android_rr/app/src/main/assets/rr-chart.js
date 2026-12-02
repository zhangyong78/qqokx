(() => {
  'use strict';

  const svgNS = 'http://www.w3.org/2000/svg';
  const chart = document.getElementById('chart');
  if (!chart) return;

  let candles = [];
  let plan = null;
  let emaPeriods = [];
  let tickSize = 0;
  let dragCallback = null;
  let bounds = null;
  let activeLine = null;

  const colors = { up: '#35c99a', down: '#f06e78', grid: '#26343d', text: '#7f919d' };

  function node(tag, attrs = {}, content = '') {
    const element = document.createElementNS(svgNS, tag);
    for (const [key, value] of Object.entries(attrs)) element.setAttribute(key, String(value));
    if (content !== '') element.textContent = content;
    return element;
  }

  function formatPrice(value) {
    const digits = Math.max(0, Math.min(10, (String(tickSize).split('.')[1] || '').replace(/0+$/, '').length));
    return Number(value).toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits });
  }

  function emaValues(period) {
    const result = [];
    const alpha = 2 / (period + 1);
    let average = null;
    candles.forEach((bar, index) => {
      const close = Number(bar.close);
      if (!Number.isFinite(close)) { result.push(null); return; }
      average = average === null ? close : (close - average) * alpha + average;
      result.push(index >= period - 1 ? average : null);
    });
    return result;
  }

  function addText(parent, x, y, value, anchor = 'start', extra = {}) {
    parent.appendChild(node('text', { x, y, fill: colors.text, 'font-size': 10, 'font-family': 'system-ui, sans-serif', 'text-anchor': anchor, ...extra }, value));
  }

  function render() {
    while (chart.firstChild) chart.removeChild(chart.firstChild);
    const rect = chart.getBoundingClientRect();
    const width = Math.max(280, rect.width || 0);
    const height = Math.max(240, rect.height || 0);
    chart.setAttribute('viewBox', `0 0 ${width} ${height}`);
    chart.setAttribute('preserveAspectRatio', 'none');
    const left = 12, top = 20, right = Math.min(84, Math.max(64, width * .19)), bottom = 34;
    const plot = { x: left, y: top, w: width - left - right, h: height - top - bottom };
    if (!candles.length) {
      addText(chart, width / 2, height / 2, '等待 K 线行情', 'middle', { 'font-size': 13 });
      return;
    }

    const viewStart = Math.max(0, candles.length - 120);
    const visibleCandles = candles.slice(viewStart);
    const values = [];
    for (const bar of visibleCandles) values.push(Number(bar.low), Number(bar.high));
    if (plan) for (const value of [plan.entry, plan.stop, plan.target]) if (Number.isFinite(Number(value))) values.push(Number(value));
    let low = Math.min(...values), high = Math.max(...values);
    if (!(high > low)) { const padding = Math.abs(high || 1) * .01; low -= padding; high += padding; }
    const pad = (high - low) * .07;
    low -= pad; high += pad;
    const y = value => plot.y + (high - value) / (high - low) * plot.h;
    const x = index => plot.x + (index + .5) / visibleCandles.length * plot.w;
    bounds = { plot, low, high, y, width, height };

    for (let i = 0; i <= 4; i++) {
      const price = high - (high - low) * i / 4;
      const py = y(price);
      chart.appendChild(node('line', { x1: plot.x, y1: py, x2: plot.x + plot.w, y2: py, stroke: colors.grid, 'stroke-width': 1 }));
      addText(chart, width - right + 7, py + 3, formatPrice(price));
    }

    for (let i = 0; i < visibleCandles.length; i++) {
      const bar = visibleCandles[i];
      const open = Number(bar.open), close = Number(bar.close), highPrice = Number(bar.high), lowPrice = Number(bar.low);
      if (![open, close, highPrice, lowPrice].every(Number.isFinite)) continue;
      const cx = x(i);
      const candleWidth = Math.max(2, Math.min(11, plot.w / visibleCandles.length * .62));
      const color = close >= open ? colors.up : colors.down;
      chart.appendChild(node('line', { x1: cx, y1: y(highPrice), x2: cx, y2: y(lowPrice), stroke: color, 'stroke-width': 1.2 }));
      const topBody = Math.min(y(open), y(close));
      const bodyHeight = Math.max(1, Math.abs(y(open) - y(close)));
      chart.appendChild(node('rect', { x: cx - candleWidth / 2, y: topBody, width: candleWidth, height: bodyHeight, rx: .7, fill: color }));
    }

    const emaPalette = ['#e5b85c', '#68a9ee', '#b98be5', '#e990bc'];
    emaPeriods.forEach((period, seriesIndex) => {
      const valuesForEma = emaValues(Number(period));
      let path = '';
      valuesForEma.slice(viewStart).forEach((value, index) => {
        if (value === null) return;
        path += `${path ? ' L' : 'M'}${x(index).toFixed(2)},${y(value).toFixed(2)}`;
      });
      if (path) chart.appendChild(node('path', { d: path, fill: 'none', stroke: emaPalette[seriesIndex % emaPalette.length], 'stroke-width': 1.35, opacity: .88 }));
    });

    if (plan) {
      const specs = [
        ['entry', plan.entry, 'E', '#67b8ef'],
        ['stop', plan.stop, 'S', '#f07882'],
        ['target', plan.target, 'T', '#37cf9d']
      ];
      for (const [key, value, label, color] of specs) {
        if (!Number.isFinite(Number(value))) continue;
        const py = y(Number(value));
        const group = node('g', { 'data-line': key, style: 'cursor:ns-resize;touch-action:none' });
        group.appendChild(node('line', { x1: plot.x, y1: py, x2: plot.x + plot.w, y2: py, stroke: color, 'stroke-width': 1.5, 'stroke-dasharray': '5 4' }));
        group.appendChild(node('rect', { x: width - right + 3, y: py - 10, width: right - 7, height: 20, rx: 5, fill: color }));
        addText(group, width - right + 7, py + 3, `${label} ${formatPrice(value)}`, 'start', { fill: '#101820', 'font-size': 9, 'font-weight': 700 });
        group.appendChild(node('rect', { x: plot.x, y: py - 10, width: width - plot.x - 4, height: 20, fill: 'transparent', 'pointer-events': 'all' }));
        chart.appendChild(group);
      }
    }

    const last = visibleCandles[visibleCandles.length - 1];
    const time = new Date(Number(last.ts));
    const timeLabel = Number.isNaN(time.getTime()) ? '' : time.toLocaleString([], { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' });
    addText(chart, plot.x, height - 8, visibleCandles[0].ts ? new Date(Number(visibleCandles[0].ts)).toLocaleDateString([], { month: '2-digit', day: '2-digit' }) : '');
    addText(chart, plot.x + plot.w, height - 8, timeLabel, 'end');
    addText(chart, width - right / 2, 11, '价格', 'middle', { 'font-size': 9 });

    chart.querySelectorAll('[data-line]').forEach(group => {
      group.addEventListener('pointerdown', event => {
        if (!bounds) return;
        activeLine = group.getAttribute('data-line');
        chart.setPointerCapture?.(event.pointerId);
        event.preventDefault();
      });
    });
  }

  chart.addEventListener('pointermove', event => {
    if (!activeLine || !bounds || typeof dragCallback !== 'function') return;
    const rect = chart.getBoundingClientRect();
    const ratio = (event.clientY - rect.top) / Math.max(1, rect.height);
    const localY = ratio * bounds.height;
    const value = bounds.high - (localY - bounds.plot.y) / bounds.plot.h * (bounds.high - bounds.low);
    if (!Number.isFinite(value)) return;
    const step = Number(tickSize);
    const snapped = step > 0 ? Math.round(value / step) * step : value;
    dragCallback(activeLine, snapped);
  });
  chart.addEventListener('pointerup', () => { activeLine = null; });
  chart.addEventListener('pointercancel', () => { activeLine = null; });

  const observer = new ResizeObserver(render);
  observer.observe(chart);

  window.RRChart = {
    draw(nextCandles, nextPlan, nextEmaPeriods, nextTick, onDrag) {
      candles = Array.isArray(nextCandles) ? nextCandles : [];
      plan = nextPlan && typeof nextPlan === 'object' ? nextPlan : null;
      emaPeriods = Array.isArray(nextEmaPeriods) ? nextEmaPeriods.filter(value => Number(value) > 0) : [];
      tickSize = Number(nextTick) || 0;
      dragCallback = typeof onDrag === 'function' ? onDrag : null;
      render();
    }
  };
})();
