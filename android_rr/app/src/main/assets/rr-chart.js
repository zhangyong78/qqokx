(() => {
  'use strict';

  const svgNS = 'http://www.w3.org/2000/svg';
  const chart = document.getElementById('chart');
  if (!chart) return;

  let candles = [];
  let plan = null;
  let pendingOrders = [];
  let positionOverlays = [];
  let emaPeriods = [];
  let emaSlots = [];
  let tickSize = 0;
  let dragCallback = null;
  let bounds = null;
  let activeLine = null;
  let activeLinePointerId = null;
  let lineScale = null;
  let viewStart = 0;
  let visibleCount = 120;
  let pointerGesture = null;
  let touchPoints = new Map();
  let renderQueued = false;
  let viewportCallback = null;
  let lastViewportKey = '';
  let emaSource = null;
  let emaCache = new Map();
  let pendingCandles = null;
  const MIN_VISIBLE = 20, MAX_VISIBLE = 240;

  const colors = { up: '#35c99a', down: '#f06e78', grid: '#26343d', text: '#7f919d' };

  function refreshColors() {
    const style = getComputedStyle(document.documentElement);
    colors.up = style.getPropertyValue('--chart-up').trim() || '#35c99a';
    colors.down = style.getPropertyValue('--chart-down').trim() || '#f06e78';
    colors.grid = style.getPropertyValue('--chart-grid').trim() || '#26343d';
    colors.text = style.getPropertyValue('--chart-text').trim() || '#7f919d';
  }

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
    if (emaSource !== candles) { emaSource = candles; emaCache = new Map(); }
    if (emaCache.has(period)) return emaCache.get(period);
    const result = [];
    const alpha = 2 / (period + 1);
    let average = null;
    candles.forEach((bar, index) => {
      const close = Number(bar.close);
      if (!Number.isFinite(close)) { result.push(null); return; }
      average = average === null ? close : (close - average) * alpha + average;
      result.push(index >= period - 1 ? average : null);
    });
    emaCache.set(period, result);
    return result;
  }

  function queueRender() {
    if (renderQueued) return;
    renderQueued = true;
    requestAnimationFrame(() => { renderQueued = false; render(); });
  }

  function emitViewport() {
    if (!viewportCallback) return;
    const state = { start: viewStart, end: Math.min(candles.length, viewStart + visibleCount), visible: Math.min(visibleCount, candles.length), total: candles.length, atLatest: viewStart + visibleCount >= candles.length };
    const key = `${state.start}:${state.end}:${state.visible}:${state.total}:${state.atLatest}`;
    if (key === lastViewportKey) return;
    lastViewportKey = key;
    viewportCallback(state);
  }

  function clampViewport() {
    visibleCount = Math.max(MIN_VISIBLE, Math.min(MAX_VISIBLE, visibleCount));
    viewStart = Math.max(0, Math.min(Math.max(0, candles.length - visibleCount), viewStart));
  }

  function zoomAt(factor, anchorRatio = 1) {
    const oldCount = visibleCount;
    const nextCount = Math.max(MIN_VISIBLE, Math.min(MAX_VISIBLE, Math.round(oldCount / factor)));
    const anchor = viewStart + oldCount * anchorRatio;
    visibleCount = nextCount;
    viewStart = anchor - nextCount * anchorRatio;
    clampViewport(); queueRender();
  }

  function zoomLatest(factor) {
    if (!(Number(factor) > 0)) return;
    if (Number(factor) > 1) viewStart = Math.max(0, candles.length - visibleCount);
    zoomAt(Number(factor), 1);
  }

  function addText(parent, x, y, value, anchor = 'start', extra = {}) {
    parent.appendChild(node('text', { x, y, fill: colors.text, 'font-size': 10, 'font-family': 'system-ui, sans-serif', 'text-anchor': anchor, ...extra }, value));
  }

  function render() {
    refreshColors();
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

    clampViewport();
    const visibleCandles = candles.slice(viewStart, viewStart + visibleCount);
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
    bounds.viewStart = viewStart; bounds.visibleCount = visibleCandles.length;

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
      chart.appendChild(node('rect', { x: cx - candleWidth / 2, y: topBody, width: candleWidth, height: bodyHeight, rx: .7, fill: color, 'data-candle-ts': bar.ts }));
    }

    const emaStyles = [
      { color: '#f0717d', width: 2 },
      { color: '#36c49a', width: 2 },
      { color: '#b08ae0', width: 2, dash: '8 8' },
      { color: '#f08a55', width: 2, dash: '8 8' }
    ];
    emaPeriods.forEach((period, seriesIndex) => {
      const slot = emaSlots[seriesIndex] ?? seriesIndex;
      const style = emaStyles[slot];
      if (!style) return;
      const valuesForEma = emaValues(Number(period));
      let path = '';
      valuesForEma.slice(viewStart, viewStart + visibleCandles.length).forEach((value, index) => {
        if (value === null) return;
        path += `${path ? ' L' : 'M'}${x(index).toFixed(2)},${y(value).toFixed(2)}`;
      });
      if (path) chart.appendChild(node('path', { d: path, fill: 'none', stroke: style.color, 'stroke-width': style.width, ...(style.dash ? { 'stroke-dasharray': style.dash } : {}) }));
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

    // Live orders belong to the current chart edge. Hide them while the user is
    // inspecting older candles, and never let distant order prices rescale candles.
    const atLatest = viewStart + visibleCount >= candles.length;
    if (atLatest && pendingOrders.length) {
      const orders = pendingOrders.map(order => {
        const price = Number(order.px);
        const size = Number(order.sz);
        const filled = Number(order.accFillSz) || 0;
        const remaining = Number.isFinite(size) ? Math.max(0, size - filled) : null;
        return { order, price, remaining };
      }).filter(item => Number.isFinite(item.price) && item.remaining !== 0);
      const sorted = orders.map(item => ({ ...item, rawY: y(item.price) })).sort((a, b) => a.rawY - b.rawY);
      const labelSlots = [];
      for (const item of sorted) {
        const { order, price, remaining, rawY } = item;
        const clippedY = Math.max(plot.y + 5, Math.min(plot.y + plot.h - 5, rawY));
        const side = String(order.side || '').toLowerCase();
        const color = side === 'buy' ? '#36b7a0' : '#e98758';
        const roundedRemaining = remaining == null ? null : Number(remaining.toPrecision(8));
        const label = `${side === 'buy' ? '买' : side === 'sell' ? '卖' : '挂单'}${roundedRemaining == null ? '' : ` ${roundedRemaining}`}`;
        const candidates = [0, ...Array.from({ length: 12 }, (_, i) => (i + 1) * 18).flatMap(offset => [-offset, offset])];
        const labelY = candidates.map(offset => clippedY + offset).find(candidate =>
          candidate >= plot.y + 9 && candidate <= plot.y + plot.h - 9 && !labelSlots.some(slot => Math.abs(slot - candidate) < 18)
        );
        if (labelY == null) continue;
        labelSlots.push(labelY);
        const group = node('g', { 'pointer-events': 'none', 'data-pending-order': order.ordId || '' });
        const offscreen = rawY < plot.y || rawY > plot.y + plot.h;
        if (!offscreen) group.appendChild(node('line', {
          x1: plot.x, y1: clippedY, x2: plot.x + plot.w, y2: clippedY,
          stroke: color, 'stroke-width': 1.5, 'stroke-dasharray': '7 4', opacity: .95
        }));
        if (offscreen) {
          const direction = rawY < plot.y ? -1 : 1;
          const edgeX = plot.x + 5;
          const points = direction < 0
            ? `${edgeX - 4},${clippedY + 4} ${edgeX + 4},${clippedY + 4} ${edgeX},${clippedY - 3}`
            : `${edgeX - 4},${clippedY - 4} ${edgeX + 4},${clippedY - 4} ${edgeX},${clippedY + 3}`;
          group.appendChild(node('polygon', { points, fill: color }));
        }
        group.appendChild(node('rect', { x: width - right + 3, y: labelY - 9, width: right - 7, height: 18, rx: 4, fill: color }));
        addText(group, width - right + 6, labelY + 3, `${label} ${formatPrice(price)}`, 'start', {
          fill: '#101820', 'font-size': 8, 'font-weight': 700
        });
        chart.appendChild(group);
      }
    }

    if (atLatest && positionOverlays.length) {
      for (const position of positionOverlays) {
        const price = Number(position.avgPx), size = Number(position.pos);
        if (!(price > 0) || !Number.isFinite(size) || size === 0) continue;
        const direction = String(position.posSide || '').toLowerCase();
        const side = direction === 'short' || (direction !== 'long' && size < 0) ? '空' : '多';
        const rawY = y(price), clippedY = Math.max(plot.y + 5, Math.min(plot.y + plot.h - 5, rawY));
        const color = side === '多' ? '#42c59b' : '#ec7880';
        const group = node('g', { 'pointer-events': 'none', 'data-position-overlay': position.instId || '' });
        if (rawY >= plot.y && rawY <= plot.y + plot.h) group.appendChild(node('line', { x1:plot.x, y1:clippedY, x2:plot.x+plot.w, y2:clippedY, stroke:color, 'stroke-width':1.6, 'stroke-dasharray':'3 5' }));
        group.appendChild(node('rect', { x:width-right+3, y:clippedY-9, width:right-7, height:18, rx:4, fill:color }));
        addText(group, width-right+6, clippedY+3, `持仓${side} ${formatPrice(price)}`, 'start', { fill:'#101820', 'font-size':8, 'font-weight':700 });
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
        if (!bounds || pointerGesture || activeLine) return;
        event.stopPropagation();
        activeLine = group.getAttribute('data-line');
        activeLinePointerId = event.pointerId;
        lineScale = { ...bounds, rect: chart.getBoundingClientRect() };
        chart.setPointerCapture?.(event.pointerId);
        event.preventDefault();
      });
    });
    emitViewport();
  }

  chart.addEventListener('pointerdown', event => {
    if (activeLine || !bounds || event.button !== 0) return;
    if (!pointerGesture) {
      pointerGesture = { id: event.pointerId, x: event.clientX, start: viewStart, scale: { plot: bounds.plot, visibleCount } };
    }
    chart.setPointerCapture?.(event.pointerId);
  });
  chart.addEventListener('pointermove', event => {
    if (touchPoints.has(event.pointerId)) touchPoints.set(event.pointerId, { x: event.clientX, y: event.clientY });
    if (activeLine) return;
    if (touchPoints.size >= 2) {
      const pts = [...touchPoints.values()];
      const dist = Math.hypot(pts[0].x - pts[1].x, pts[0].y - pts[1].y);
      const centerX = (pts[0].x + pts[1].x) / 2;
      const rect = chart.getBoundingClientRect();
      const ratio = bounds ? Math.max(0, Math.min(1, (centerX - rect.left - bounds.plot.x) / bounds.plot.w)) : .5;
      if (pointerGesture?.pinchDist && dist > 0) {
        const factor = dist / pointerGesture.pinchDist;
        if (factor > 1) zoomLatest(factor);
        else zoomAt(factor, ratio);
      }
      pointerGesture = { ...(pointerGesture || {}), pinchDist: dist };
      return;
    }
    if (pointerGesture?.id === event.pointerId && bounds) {
      const dx = event.clientX - pointerGesture.x;
      const scale = pointerGesture.scale || bounds;
      viewStart = pointerGesture.start - Math.round(dx / scale.plot.w * scale.visibleCount);
      clampViewport(); queueRender();
    }
  });
  const endPointer = event => {
    touchPoints.delete(event.pointerId);
    if (pointerGesture?.id === event.pointerId || (touchPoints.size < 2 && pointerGesture?.pinchDist)) pointerGesture = null;
    if (activeLinePointerId === event.pointerId) { activeLine = null; activeLinePointerId = null; lineScale = null; }
    if (!pointerGesture && pendingCandles) { const next = pendingCandles; pendingCandles = null; applyCandles(next); }
  };
  chart.addEventListener('pointerup', endPointer);
  chart.addEventListener('pointercancel', endPointer);
  chart.addEventListener('lostpointercapture', endPointer);
  chart.addEventListener('pointerdown', event => { if (event.pointerType === 'touch') touchPoints.set(event.pointerId, { x: event.clientX, y: event.clientY }); });
  chart.addEventListener('wheel', event => {
    event.preventDefault();
    const rect = chart.getBoundingClientRect();
    const ratio = bounds ? Math.max(0, Math.min(1, (event.clientX - rect.left - bounds.plot.x) / bounds.plot.w)) : .5;
    zoomAt(event.deltaY < 0 ? 1.15 : 1 / 1.15, ratio);
  }, { passive: false });

  chart.addEventListener('pointermove', event => {
    if (!activeLine || activeLinePointerId !== event.pointerId || !lineScale || typeof dragCallback !== 'function') return;
    const ratio = (event.clientY - lineScale.rect.top) / Math.max(1, lineScale.rect.height);
    const localY = ratio * lineScale.height;
    const value = lineScale.high - (localY - lineScale.plot.y) / lineScale.plot.h * (lineScale.high - lineScale.low);
    if (!Number.isFinite(value)) return;
    const step = Number(tickSize);
    const snapped = step > 0 ? Math.round(value / step) * step : value;
    dragCallback(activeLine, snapped);
  });

  const observer = new ResizeObserver(queueRender);
  observer.observe(chart);
  window.addEventListener('qqokx-theme-change', queueRender);

  window.RRChart = {
    draw(nextCandles, nextPlan, nextEmaPeriods, nextTick, onDrag, onViewportChange, orderRows, nextEmaSlots, nextPositions) {
      const next = Array.isArray(nextCandles) ? nextCandles : [];
      if (pointerGesture && candles.length && candles !== next) pendingCandles = next;
      else applyCandles(next);
      plan = nextPlan && typeof nextPlan === 'object' ? nextPlan : null;
      pendingOrders = Array.isArray(orderRows) ? orderRows.filter(order =>
        order && ['live', 'partially_filled'].includes(String(order.state || '').toLowerCase())
      ) : [];
      positionOverlays = Array.isArray(nextPositions) ? nextPositions.filter(position => position && Number(position.avgPx) > 0 && Number(position.pos) !== 0) : [];
      emaPeriods = Array.isArray(nextEmaPeriods) ? nextEmaPeriods.filter(value => Number(value) > 0) : [];
      emaSlots = Array.isArray(nextEmaSlots) ? nextEmaSlots : emaPeriods.map((_, index) => index);
      tickSize = Number(nextTick) || 0;
      dragCallback = typeof onDrag === 'function' ? onDrag : null;
      viewportCallback = typeof onViewportChange === 'function' ? onViewportChange : null;
      queueRender();
    },
    resetViewport() { visibleCount = 120; viewStart = Math.max(0, candles.length - visibleCount); queueRender(); },
    zoom(factor) { zoomLatest(factor); }
  };

  function applyCandles(next) {
    if (!candles.length) viewStart = Math.max(0, next.length - visibleCount);
    else if (candles !== next) {
      const wasAtLatest = viewStart + visibleCount >= candles.length;
      if (wasAtLatest) viewStart = Math.max(0, next.length - visibleCount);
      else {
        const anchorTs = candles[Math.min(candles.length - 1, viewStart + visibleCount - 1)]?.ts;
        if (anchorTs != null) {
          const idx = next.findIndex(bar => Number(bar.ts) >= Number(anchorTs));
          if (idx >= 0) viewStart = idx - visibleCount + 1;
        }
      }
    }
    candles = next;
    clampViewport(); queueRender();
  }
})();
