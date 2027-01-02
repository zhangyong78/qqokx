(() => {
  'use strict';

  const svgNS = 'http://www.w3.org/2000/svg';
  const weekdayFormatter = new Intl.DateTimeFormat('zh-CN', { weekday: 'short' });
  const cursorDateFormatter = new Intl.DateTimeFormat('zh-CN', { year: 'numeric', month: '2-digit', day: '2-digit' });
  const cursorTimeFormatter = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', hour12: false });
  const chart = document.getElementById('chart');
  if (!chart) return;

  let candles = [];
  let plan = null;
  let pendingOrders = [];
  let positionOverlays = [];
  let emaPeriods = [];
  let emaSlots = [];
  let emaCandlesSource = [];
  let tickSize = 0;
  let dragCallback = null;
  let orderDragCallback = null;
  let bounds = null;
  let activeLine = null;
  let activeLinePointerId = null;
  let lineScale = null;
  let activeOrder = null;
  let activeOrderField = null;
  let activeOrderValue = null;
  let viewStart = 0;
  let visibleCount = 120;
  let pointerGesture = null;
  let touchPoints = new Map();
  let renderQueued = false;
  let viewportCallback = null;
  let lastViewportKey = '';
  let emaSource = null;
  let emaCache = new Map();
  let crosshairPoint = null;
  let cursorInstrument = null;
  let displayOptions = { average: false, averageLine: false, reverse: false, xzzb: false, xzzbMa:false, structure: false, structureLevels:false, ema15ma50:false };
  let vpOptions = { visible: false, fixed: false, rangeKey: '', range: null, selecting: false, onRange: null };
  let vpSelection = null;
  let vpCache = new Map();
  let avwapOptions = { enabled: false, showName: true, showValue: true, showReference: true, showFill: true, anchorMs: null, stepMs: 0, selecting: false, onAnchor: null, onStatus: null };
  let activeAvwapPointerId = null, dragAnchorMs = null, avwapCache = null;
  let lastAvwapStatus = null;
  let pendingCandles = null;
  const MIN_VISIBLE = 20, MAX_VISIBLE = 240;

  const colors = { up: '#35c99a', down: '#f06e78', grid: '#26343d', text: '#7f919d', paper:'#edf3f8', surface:'#151d27', line:'#2a3542' };

  function refreshColors() {
    const style = getComputedStyle(document.documentElement);
    colors.up = style.getPropertyValue('--chart-up').trim() || '#35c99a';
    colors.down = style.getPropertyValue('--chart-down').trim() || '#f06e78';
    colors.grid = style.getPropertyValue('--chart-grid').trim() || '#26343d';
    colors.text = style.getPropertyValue('--chart-text').trim() || '#7f919d';
    colors.paper = style.getPropertyValue('--paper').trim() || '#edf3f8';
    colors.surface = style.getPropertyValue('--surface').trim() || '#151d27';
    colors.line = style.getPropertyValue('--line').trim() || '#2a3542';
  }

  function node(tag, attrs = {}, content = '') {
    const element = document.createElementNS(svgNS, tag);
    for (const [key, value] of Object.entries(attrs)) element.setAttribute(key, String(value));
    if (content !== '') element.textContent = content;
    return element;
  }

  function priceDigits(value) {
    const [coefficient, exponentText] = String(Math.abs(Number(value))).toLowerCase().split('e');
    const fractionDigits = (coefficient.split('.')[1] || '').length;
    const exponent = Number(exponentText || 0);
    return Math.max(0, Math.min(10, fractionDigits - exponent));
  }

  function formatPrice(value) {
    const digits = priceDigits(tickSize);
    return Number(value).toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits });
  }

  // Use the same font as the SVG, without forcing layout of the chart on every pan.
  const labelContext = document.createElement('canvas').getContext('2d');
  function labelWidth(text, size = 9, weight = 700) {
    labelContext.font = `${weight} ${size}px system-ui, sans-serif`;
    return Math.ceil(labelContext.measureText(text).width);
  }

  function orderTag(order) {
    const price = Number(order.px);
    const size = order.sz == null || order.sz === '' ? NaN : Number(order.sz);
    const remaining = Number.isFinite(size) ? Math.max(0, size - (Number(order.accFillSz) || 0)) : null;
    if (!Number.isFinite(price) || remaining === 0) return null;
    const side = String(order.side || '').toLowerCase();
    const direction = order.overlayLabel || (side === 'buy' ? '买' : side === 'sell' ? '卖' : '挂单');
    const contracts = remaining == null ? '' : `${Number(remaining.toPrecision(8))}张`;
    let first = direction;
    if (order.coinQty != null && order.coinQty !== '' && Number.isFinite(Number(order.coinQty))) {
      const qty = Number(order.coinQty).toLocaleString('en-US', {useGrouping:false, maximumSignificantDigits:8});
      const unit = order.coinCcy || 'BTC';
      first = `${direction} ${qty} ${unit}`;
    }
    return {order, price, side, first, second:contracts, priceText:formatPrice(price)};
  }

  function emaValues(period, source = candles) {
    if (emaSource !== source) { emaSource = source; emaCache = new Map(); }
    if (emaCache.has(period)) return emaCache.get(period);
    const result = [];
    const alpha = 2 / (period + 1);
    let average = null;
    source.forEach((bar, index) => {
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
    const state = { start: viewStart, end: Math.min(candles.length, viewStart + visibleCount), visible: Math.min(visibleCount, candles.length), total: candles.length, atLatest: viewStart === Math.max(0, candles.length - visibleCount) };
    const key = `${state.start}:${state.end}:${state.visible}:${state.total}:${state.atLatest}`;
    if (key === lastViewportKey) return;
    lastViewportKey = key;
    viewportCallback(state);
  }

  function clampViewport() {
    visibleCount = Math.max(MIN_VISIBLE, Math.min(MAX_VISIBLE, visibleCount));
    const futureSlots = Math.max(1, Math.floor(visibleCount * .5));
    viewStart = Math.max(0, Math.min(Math.max(0, candles.length - visibleCount + futureSlots), Math.round(viewStart)));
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

  function volumeProfile(rows, rowCount = 24) {
    const valid = rows.map(bar => ({ low:Number(bar.low), high:Number(bar.high), open:Number(bar.open), close:Number(bar.close), volume:Number(bar.avwapVolume ?? bar.volume ?? bar.vol) }))
      .filter(bar => [bar.low,bar.high,bar.open,bar.close,bar.volume].every(Number.isFinite) && bar.high >= bar.low && bar.volume > 0);
    if (!valid.length) return null;
    const low = Math.min(...valid.map(bar => bar.low)), high = Math.max(...valid.map(bar => bar.high));
    if (!(high > low)) return null;
    const step = (high - low) / rowCount;
    const bins = Array.from({length:rowCount},(_,i)=>({low:low+i*step,high:low+(i+1)*step,up:0,down:0}));
    for (const bar of valid) {
      const side = bar.close >= bar.open ? 'up' : 'down', span = bar.high - bar.low;
      if (span <= 0) { const i=Math.max(0,Math.min(rowCount-1,Math.floor((bar.close-low)/step))); bins[i][side]+=bar.volume; continue; }
      const first=Math.max(0,Math.min(rowCount-1,Math.floor((bar.low-low)/step)));
      const last=Math.max(0,Math.min(rowCount-1,Math.ceil((bar.high-low)/step)-1));
      for(let i=first;i<=last;i++){const overlap=Math.max(0,Math.min(bar.high,bins[i].high)-Math.max(bar.low,bins[i].low));if(overlap>0)bins[i][side]+=bar.volume*overlap/span;}
    }
    const totals=bins.map(bin=>bin.up+bin.down), total=totals.reduce((a,b)=>a+b,0);
    if (!(total>0)) return null;
    const poc=totals.indexOf(Math.max(...totals)), target=total*.70;let first=poc,last=poc,acc=totals[poc];
    while(acc<target&&(first>0||last<rowCount-1)){const above=first>0?totals[first-1]:-1,below=last<rowCount-1?totals[last+1]:-1;if(above>=below&&first>0){first--;acc+=totals[first];}else if(last<rowCount-1){last++;acc+=totals[last];}else break;}
    return {bins,poc:(bins[poc].low+bins[poc].high)/2,val:bins[first].low,vah:bins[last].high,max:Math.max(...totals)};
  }

  function volumeProfileAt(key, first, last) {
    const cacheKey=`${key}:${first}:${last}:${candles.length}:${candles.at(-1)?.ts}`;
    if(!vpCache.has(cacheKey)){if(vpCache.size>8)vpCache.clear();vpCache.set(cacheKey,volumeProfile(candles.slice(first,last+1)));}
    return vpCache.get(cacheKey);
  }

  function drawVolumeProfile(profile, plot, y, first, last, mode) {
    if(!profile)return;
    const xAt=index=>plot.x+(index-viewStart+.5)/visibleCount*plot.w;
    const maxWidth=Math.min(170,Math.max(56,plot.w*.2));
    const selectionWidth=(last-first+1)/visibleCount*plot.w;
    const widthCap=mode==='visible'?maxWidth:Math.min(maxWidth,Math.max(2,selectionWidth));
    const leftEdge=mode==='visible'?plot.x+plot.w-widthCap:Math.max(plot.x,Math.min(plot.x+plot.w-widthCap,xAt(first)-selectionWidth/2));
    const rightEdge=mode==='visible'?plot.x+plot.w:leftEdge+widthCap;
    const group=node('g',{'data-volume-profile':mode,'pointer-events':'none'});
    const upColor=document.documentElement.dataset.theme==='light'?'#0f9d79':'#20c997';
    const downColor=document.documentElement.dataset.theme==='light'?'#e45b72':'#f05b78';
    for(const bin of profile.bins){
      const total=bin.up+bin.down;if(!(total>0))continue;
      const width=widthCap*Math.min(1,total/profile.max), y1=y(bin.high),y2=y(bin.low), top=Math.min(y1,y2),height=Math.max(1,Math.abs(y2-y1)-.4);
      const base=mode==='visible'?rightEdge-width:leftEdge, downWidth=width*bin.down/total, upWidth=width-downWidth;
      const opacity=(bin.high>profile.val&&bin.low<profile.vah) ? 0.36 : 0.22;
      group.appendChild(node('rect',{x:base,y:top,width:downWidth,height,fill:downColor,opacity}));
      group.appendChild(node('rect',{x:base+downWidth,y:top,width:upWidth,height,fill:upColor,opacity}));
    }
    const lineStart=mode==='visible'?rightEdge-maxWidth:leftEdge,lineEnd=mode==='visible'?rightEdge:rightEdge;
    for(const price of [profile.val,profile.vah]){const py=y(price);group.appendChild(node('line',{x1:lineStart,y1:py,x2:lineEnd,y2:py,stroke:colors.text,'stroke-dasharray':'3 3','stroke-width':1,opacity:.65}));}
    const pocY=y(profile.poc);group.appendChild(node('line',{x1:mode==='visible'?plot.x:lineStart,y1:pocY,x2:mode==='visible'?plot.x+plot.w:lineEnd,y2:pocY,stroke:'#e9a92d','stroke-width':1.5}));
    addText(group,Math.min(plot.x+plot.w-4,Math.max(plot.x+5,lineStart+3)),Math.max(plot.y+11,pocY-4),`${mode==='visible'?'VP':'固定VP'} POC ${formatPrice(profile.poc)}`,'start',{fill:'#bd8414','font-size':9,'font-weight':700,stroke:colors.surface,'stroke-width':2,'paint-order':'stroke'});
    chart.appendChild(group);
  }

  function vpBarAt(event) {
    if(!bounds)return null;
    const rect=chart.getBoundingClientRect(),px=(event.clientX-rect.left)*bounds.width/Math.max(1,rect.width),py=(event.clientY-rect.top)*bounds.height/Math.max(1,rect.height),plot=bounds.plot;
    if(px<plot.x||px>=plot.x+plot.w||py<plot.y||py>plot.y+plot.h)return null;
    return Math.max(0,Math.min(candles.length-1,bounds.viewStart+Math.floor((px-plot.x)/plot.w*bounds.visibleCount)));
  }

  function persistVpRange(range) {
    vpOptions.range=range;
    if(vpOptions.rangeKey){try{if(range)localStorage.setItem(`rrVpRange:${vpOptions.rangeKey}`,JSON.stringify(range));else localStorage.removeItem(`rrVpRange:${vpOptions.rangeKey}`);}catch(_){}}
    vpOptions.onRange?.(range);
    queueRender();
  }

  chart.addEventListener('pointerdown',event=>{
    if(!vpOptions.selecting||event.button!==0||activeLine||activeAvwapPointerId!=null)return;
    const index=vpBarAt(event);if(index==null)return;
    event.preventDefault();event.stopImmediatePropagation();
    vpSelection={pointerId:event.pointerId,start:index,current:index};
    crosshairPoint=null;chart.querySelector('[data-crosshair]')?.setAttribute('visibility','hidden');
    chart.setPointerCapture?.(event.pointerId);queueRender();
  },true);
  chart.addEventListener('pointermove',event=>{
    if(!vpSelection||vpSelection.pointerId!==event.pointerId)return;
    event.preventDefault();event.stopImmediatePropagation();
    const index=vpBarAt(event);if(index!=null&&index!==vpSelection.current){vpSelection.current=index;queueRender();}
  },true);
  const endVpSelection=event=>{
    if(!vpSelection||vpSelection.pointerId!==event.pointerId)return;
    event.preventDefault();event.stopImmediatePropagation();
    const selected=vpSelection;vpSelection=null;vpOptions.selecting=false;
    if(event.type==='pointerup'){
      const a=candles[selected.start]?.ts,b=candles[selected.current]?.ts;
      if(Number.isFinite(Number(a))&&Number.isFinite(Number(b)))persistVpRange([Math.min(Number(a),Number(b)),Math.max(Number(a),Number(b))]);
    }
    queueRender();
  };
  chart.addEventListener('pointerup',endVpSelection,true);
  chart.addEventListener('pointercancel',endVpSelection,true);

  function updateCrosshair() {
    const group = chart.querySelector('[data-crosshair]');
    if (!crosshairPoint || !bounds || !group) return;
    const rect = chart.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = bounds.width / rect.width, sy = bounds.height / rect.height;
    const px = Math.max(bounds.plot.x, Math.min(bounds.plot.x + bounds.plot.w, (crosshairPoint.x - rect.left) * sx));
    const py = Math.max(bounds.plot.y, Math.min(bounds.plot.y + bounds.plot.h, (crosshairPoint.y - rect.top) * sy));
    const localIndex = Math.min(bounds.visibleCount - 1, Math.max(0, Math.floor((px - bounds.plot.x) / bounds.plot.w * bounds.visibleCount)));
    const candle = candles[bounds.viewStart + localIndex];
    if (!candle) { group.setAttribute('visibility', 'hidden'); return; }
    const displayValue = bounds.high - (py - bounds.plot.y) / bounds.plot.h * (bounds.high - bounds.low);
    const price = displayOptions.reverse && bounds.reverseAnchor > 0 ? bounds.reverseAnchor * bounds.reverseAnchor / displayValue : displayValue;
    const vertical = group.querySelector('[data-crosshair-v]'), horizontal = group.querySelector('[data-crosshair-h]');
    vertical.setAttribute('x1', px); vertical.setAttribute('x2', px); vertical.setAttribute('y1', bounds.plot.y); vertical.setAttribute('y2', bounds.plot.y + bounds.plot.h);
    horizontal.setAttribute('x1', bounds.plot.x); horizontal.setAttribute('x2', bounds.plot.x + bounds.plot.w); horizontal.setAttribute('y1', py); horizontal.setAttribute('y2', py);
    const priceEdge = bounds.plot.x + bounds.plot.w;
    const occupied = bounds.tags.some(tag => Math.abs(tag.cy - py) < tag.h / 2 + 10);
    const labelX = occupied ? priceEdge - bounds.tagWidth - 2 : priceEdge + 3;
    const priceBg = group.querySelector('[data-crosshair-price-bg]'), priceText = group.querySelector('[data-crosshair-price]');
    priceBg.setAttribute('x', labelX); priceBg.setAttribute('y', py - 9);
    priceText.setAttribute('x', labelX + 3); priceText.setAttribute('y', py + 3); priceText.textContent = formatPrice(price);
    const date = new Date(Number(candle.ts));
    const validDate = !Number.isNaN(date.getTime());
    const timeLabel = validDate ? `${cursorDateFormatter.format(date)} ${weekdayFormatter.format(date)} ${cursorTimeFormatter.format(date)}` : '';
    const timeBg = group.querySelector('[data-crosshair-time-bg]'), timeText = group.querySelector('[data-crosshair-time]');
    const timeWidth = Math.min(bounds.plot.w, Math.max(98, timeLabel.length * 5.2));
    const timeX = Math.max(bounds.plot.x, Math.min(px - timeWidth / 2, bounds.plot.x + bounds.plot.w - timeWidth));
    timeBg.setAttribute('x', timeX); timeBg.setAttribute('y', bounds.plot.y + bounds.plot.h - 17); timeBg.setAttribute('width', timeWidth);
    timeText.setAttribute('x', timeX + timeWidth / 2); timeText.setAttribute('y', bounds.plot.y + bounds.plot.h - 5); timeText.textContent = timeLabel;
    const infoBg = group.querySelector('[data-crosshair-info-bg]'), infoText = group.querySelector('[data-crosshair-info]');
    infoBg.setAttribute('fill', colors.surface);
    infoBg.setAttribute('fill-opacity', '.08');
    infoBg.setAttribute('stroke', colors.line);
    infoBg.setAttribute('stroke-opacity', '.16');
    infoText.setAttribute('fill', colors.paper);
    const index = bounds.viewStart + localIndex;
    const volume = Number(candle.volume ?? candle.vol);
    const optionReference = Number(cursorInstrument?.reference);
    const isOptionChart = cursorInstrument?.type === 'OPTION';
    const optionPrice = value => {
      const premium = formatPrice(value);
      return optionReference > 0 ? `${premium} ≈ ${(Number(value) * optionReference).toLocaleString('en-US',{maximumFractionDigits:4})} USDT` : premium;
    };
    const rows = isOptionChart ? [
      `标记价格K线 · ${candle.closed === false ? '最新（未收盘）' : '已收盘'}`,
      `开 ${optionPrice(candle.open)}`,
      `高 ${optionPrice(candle.high)}`,
      `低 ${optionPrice(candle.low)}`,
      `收 ${optionPrice(candle.close)}`,
      `游标 ${optionPrice(price)}`,
      ...(optionReference > 0 ? [`基准 ${cursorInstrument.family || '标的'} ${optionReference.toLocaleString('en-US',{maximumFractionDigits:2})}（当前参考价）`] : []),
      ...(Number.isFinite(volume) && volume > 0 ? [`成交量 ${volume.toLocaleString('en-US',{maximumFractionDigits:4})}`] : [])
    ] : [
      `开 ${formatPrice(candle.open)}  高 ${formatPrice(candle.high)}`,
      `低 ${formatPrice(candle.low)}  收 ${formatPrice(candle.close)}${Number.isFinite(volume) ? `  量 ${volume.toLocaleString('en-US',{maximumFractionDigits:4})}` : ''}`
    ];
    if (avwapOptions.enabled) {
      const item = bounds.avwap?.result[index];
      if (item) rows.push(`AVWAP ${formatPrice(item.value)}`);
    }
    const activeEma = [];
    if (displayOptions.ema !== false) emaPeriods.forEach((period, seriesIndex) => {
      const slot = emaSlots[seriesIndex] ?? seriesIndex;
      const value = emaValues(Number(period), emaCandlesSource)[index];
      if (value != null && Number.isFinite(value)) activeEma.push(`EMA${period} ${formatPrice(value)}`);
    });
    if(displayOptions.ema15ma50){for(const [label,values] of [['EMA15',emaValues(15,emaCandlesSource)],['MA50',smaSeries(emaCandlesSource,50)]]){const value=values[index];if(value!=null&&Number.isFinite(value))activeEma.push(`${label} ${formatPrice(value)}`);}}
    for (let i = 0; i < activeEma.length; i += 2) rows.push(activeEma.slice(i, i + 2).join('  '));
    while (infoText.firstChild) infoText.removeChild(infoText.firstChild);
    const infoX = bounds.plot.x + 4, infoY = bounds.plot.y + 22, infoWidth = Math.min(bounds.plot.w - 8, Math.max(isOptionChart ? 240 : 140, Math.min(isOptionChart ? 360 : 210, bounds.width - 30)));
    const rowHeight = 11, infoHeight = rows.length * rowHeight + 8;
    infoBg.setAttribute('x', infoX); infoBg.setAttribute('y', infoY); infoBg.setAttribute('width', infoWidth); infoBg.setAttribute('height', infoHeight);
    rows.forEach((row, i) => infoText.appendChild(node('tspan', { x: infoX + 5, y: infoY + 13 + i * rowHeight }, row)));
    group.setAttribute('visibility', 'visible');
  }

  function calculateAvwap() {
    const anchorMs = dragAnchorMs ?? avwapOptions.anchorMs;
    const step = avwapOptions.stepMs;
    if (avwapCache?.source === candles && avwapCache.anchorMs === anchorMs && avwapCache.step === step) return avwapCache;
    avwapCache = {source:candles, anchorMs, step, ...buildAvwap(candles, anchorMs, step)};
    return avwapCache;
  }

  function buildAvwap(candles, anchorMs, step) {
    let anchor = -1;
    if (anchorMs != null) {
      // Only the anchor needs to fall inside the interval. Accumulate all subsequent bars.
      anchor = candles.findIndex(bar => bar.ts <= anchorMs && anchorMs < Number(bar.ts) + step);
    } else {
      const start = Math.max(0, candles.length - 100);
      for (let i = start; i < candles.length; i++) {
        const candidateLow = Number(candles[i].low);
        if (Number.isFinite(candidateLow) && (anchor < 0 || candidateLow < Number(candles[anchor].low))) anchor = i;
      }
    }
    let sumV = 0, sumPV = 0;
    const result = [];
    for (let i = anchor; i >= 0 && i < candles.length; i++) {
      const bar = candles[i], h = Number(bar.high), l = Number(bar.low), c = Number(bar.close);
      const volume = Number(bar.avwapVolume ?? bar.volume ?? bar.vol);
      if (![h,l,c,volume].every(Number.isFinite) || volume < 0) continue;
      if (volume > 0) {
        sumV += volume;
        sumPV += (h + l + c) / 3 * volume;
      }
      if (sumV > 0) result[i] = {value:sumPV/sumV, close:c};
    }
    const status = anchor < 0 ? 'AVWAP 锚点不在已加载的 K 线内' : !sumV ? 'AVWAP 锚点后暂无有效成交量' : '';
    return {anchor, result, status};
  }

  function reportAvwapStatus(text) {
    if (lastAvwapStatus === text) return;
    lastAvwapStatus = text; avwapOptions.onStatus?.(text);
  }

  function drawAvwap(data, x, y, plot, start, count) {
    const color = document.documentElement.dataset.theme === 'light' ? '#6142c3' : '#c1a5ff';
    const group = node('g', { 'pointer-events':'none' });
    // Split each crossing where close meets VWAP, combining each color into one SVG path.
    const fills = ['', ''];
    let path = '', previous = null, last = null;
    for (let i = 0; i < count; i++) {
      const item = data.result[start + i];
      if (!item) { previous = null; continue; }
      const px = x(i), py = y(item.value), cy = y(item.close), diff = item.close - item.value;
      path += (previous ? ' L' : 'M') + px + ',' + py;
      if (avwapOptions.showFill && previous) {
        const a = previous;
        if (a.diff * diff < 0) {
          const fraction = a.diff / (a.diff - diff);
          const crossing = (a.x + fraction * (px - a.x)) + ',' + (a.cy + fraction * (cy - a.cy));
          fills[Number(a.diff < 0)] += `M${a.x},${a.cy} L${crossing} L${a.x},${a.y} Z`;
          fills[Number(diff < 0)] += `M${crossing} L${px},${cy} L${px},${py} Z`;
        } else {
          fills[Number(a.diff + diff < 0)] += `M${a.x},${a.cy} L${px},${cy} L${px},${py} L${a.x},${a.y} Z`;
        }
      }
      previous = {x:px, y:py, cy, diff};
      last = item;
    }
    fills.forEach((d,i) => {
      if (d) group.appendChild(node('path', {d, fill:i ? colors.down : colors.up, opacity:.18, 'data-avwap-band':''}));
    });
    if (last) {
      group.appendChild(node('path', {d:path, fill:'none', stroke:color, 'stroke-width':2, 'data-avwap-line':''}));
      const py = y(last.value);
      if (avwapOptions.showReference) group.appendChild(node('line', {x1:plot.x, y1:py, x2:plot.x+plot.w, y2:py, stroke:color, 'stroke-dasharray':'4 4', opacity:.6, 'data-avwap-reference':''}));
      const label = [avwapOptions.showName && 'AVWAP', avwapOptions.showValue && formatPrice(last.value)].filter(Boolean).join(' ');
      if (label) addText(group,plot.x+plot.w-4,plot.y+14,label,'end',{fill:color,'font-size':11,'font-weight':700,stroke:colors.surface,'stroke-width':3,'paint-order':'stroke','data-avwap-label':''});
    }
    chart.appendChild(group);
    if (data.anchor >= start && data.anchor < start + count) {
      const ax = x(data.anchor - start), ay = y(Number(candles[data.anchor].low));
      group.appendChild(node('line',{x1:ax, y1:plot.y, x2:ax, y2:plot.y+plot.h, stroke:color, 'stroke-dasharray':'2 4', opacity:.65}));
      const handle = node('g', {'data-avwap-anchor':candles[data.anchor].ts, 'pointer-events':'all', cursor:'ew-resize'});
      handle.appendChild(node('circle',{cx:ax,cy:ay,r:5,fill:colors.surface,stroke:color,'stroke-width':2}));
      const hitLeft = Math.max(plot.x, ax - 15), hitTop = Math.max(plot.y, ay - 15);
      handle.appendChild(node('rect',{x:hitLeft,y:hitTop,width:Math.min(ax+15,plot.x+plot.w)-hitLeft,
        height:Math.min(ay+15,plot.y+plot.h)-hitTop,fill:'transparent'}));
      handle.addEventListener('pointerdown', event => {
        if (activeLine || pointerGesture || activeAvwapPointerId != null || event.button !== 0) return;
        event.preventDefault(); event.stopPropagation();
        crosshairPoint = null;
        chart.querySelector('[data-crosshair]')?.setAttribute('visibility','hidden');
        activeAvwapPointerId = event.pointerId;
        chart.setPointerCapture?.(event.pointerId);
      });
      return handle;
    }
  }

  function render() {
    refreshColors();
    while (chart.firstChild) chart.removeChild(chart.firstChild);
    const rect = chart.getBoundingClientRect();
    const width = Math.max(280, rect.width || 0);
    const height = Math.max(240, rect.height || 0);
    chart.setAttribute('viewBox', `0 0 ${width} ${height}`);
    chart.setAttribute('preserveAspectRatio', 'none');
    if (!candles.length) {
      bounds = null; avwapCache = null; reportAvwapStatus('');
      addText(chart, width / 2, height / 2, '等待 K 线行情', 'middle', { 'font-size': 13 });
      return;
    }

    clampViewport();
    const visibleCandles = candles.slice(viewStart, viewStart + visibleCount);
    const allPlottedCandles = displayOptions.average ? heikinAshi(candles) : candles;
    emaCandlesSource = allPlottedCandles;
    const plottedCandles = allPlottedCandles.slice(viewStart, viewStart + visibleCount);
    const structure = (displayOptions.structure || displayOptions.structureLevels) ? swingStructure(allPlottedCandles) : null;
    const reverseAnchor = Number(candles[0]?.close) || 0;
    const displayPrice = value => displayOptions.reverse && reverseAnchor > 0 && Number(value) > 0 ? reverseAnchor * reverseAnchor / Number(value) : Number(value);
    const values = [];
    for (const bar of plottedCandles) values.push(displayPrice(bar.low), displayPrice(bar.high));
    if (displayOptions.structureLevels && structure) for (let i=viewStart;i<Math.min(allPlottedCandles.length,viewStart+visibleCandles.length);i++) {
      if (structure.high[i] != null) values.push(displayPrice(structure.high[i]));
      if (structure.low[i] != null) values.push(displayPrice(structure.low[i]));
    }
    const avwapData = avwapOptions.enabled ? calculateAvwap() : null;
    reportAvwapStatus(avwapData?.status || '');
    if (avwapData) for (let i = viewStart; i < viewStart + visibleCandles.length; i++) {
      const item = avwapData.result[i];
      if (item) values.push(displayPrice(item.value), displayPrice(item.close));
    }
    if (plan) for (const value of [plan.entry, plan.stop, plan.target]) if (Number.isFinite(Number(value))) values.push(displayPrice(value));
    let low = Math.min(...values), high = Math.max(...values);
    if (!(high > low)) { const padding = Math.abs(high || 1) * .01; low -= padding; high += padding; }
    const pad = (high - low) * .07;
    low -= pad; high += pad;
    const axisLabels = Array.from({length:5}, (_, i) => {
      const axisPrice = high - (high - low) * i / 4;
      return formatPrice(displayOptions.reverse && reverseAnchor > 0 ? reverseAnchor * reverseAnchor / axisPrice : axisPrice);
    });
    const atLatest = viewStart + visibleCount >= candles.length;
    const orders = atLatest ? pendingOrders.map(orderTag).filter(Boolean) : [];
    const showOrderLabels = displayOptions.orderLabels !== false;
    let contentWidth = Math.max(40, ...axisLabels.map(label => labelWidth(label, 10, 400)));
    if (plan) for (const value of [plan.entry, plan.stop, plan.target]) {
      contentWidth = Math.max(contentWidth, labelWidth('E ' + formatPrice(value)));
    }
    if (showOrderLabels) for (const tag of orders) {
      contentWidth = Math.max(contentWidth, labelWidth(tag.first, 9, 800), labelWidth(tag.second), labelWidth(tag.priceText));
    }
    for (const position of positionOverlays) {
      contentWidth = Math.max(contentWidth, labelWidth('持仓空 均价'), labelWidth(formatPrice(position.avgPx)));
    }
    const left = 12, top = 20, right = Math.min(90, contentWidth + 15), bottom = 34;
    const labelX = width - right + 3, tagWidth = right - 7;
    const chartArea = { x: left, y: top, w: width - left - right, h: height - top - bottom };
    const volumeHeight = Math.min(42, Math.max(24, chartArea.h * .16));
    const plot = { x: chartArea.x, y: chartArea.y, w: chartArea.w, h: chartArea.h - volumeHeight - 5 };
    const volumePlot = { x: chartArea.x, y: plot.y + plot.h + 5, w: chartArea.w, h: volumeHeight };
    function tagLine(group, baseline, text, attrs = {}) {
      const maxWidth = tagWidth - 8;
      const fit = labelWidth(text, 9, attrs['font-weight'] || 700) > maxWidth
        ? {textLength:maxWidth, lengthAdjust:'spacingAndGlyphs'} : {};
      addText(group, labelX + 4, baseline, text, 'start', {
        fill:'#101820', 'font-size':9, 'font-weight':700, ...fit, ...attrs
      });
    }
    const y = value => plot.y + (high - displayPrice(value)) / (high - low) * plot.h;
    const x = index => plot.x + (index + .5) / visibleCount * plot.w;
    bounds = { plot, low, high, y, width, height, reverseAnchor, avwap: avwapData };
    bounds.viewStart = viewStart; bounds.visibleCount = visibleCount;

    // Pack adjacent tags in price order, keeping the horizontal lines at their true prices.
    const tags = [];
    let available = plot.h + 2;
    function reserveTag(price, h) {
      if (available < h + 2 || !Number.isFinite(Number(price))) return null;
      available -= h + 2;
      const tag = {cy:y(price), h};
      tags.push(tag);
      return tag;
    }
    const planTags = {};
    if (plan) for (const key of ['entry', 'stop', 'target']) planTags[key] = reserveTag(plan[key], 20);
    const positionTags = positionOverlays.map(row => reserveTag(row.avgPx, 30));
    if (showOrderLabels) for (const item of orders) item.tag = reserveTag(item.price, 42);
    tags.sort((a,b) => a.cy - b.cy);
    let edge = plot.y;
    for (const tag of tags) {
      tag.cy = Math.max(tag.cy, edge + tag.h / 2);
      edge = tag.cy + tag.h / 2 + 2;
    }
    edge = plot.y + plot.h;
    for (let i = tags.length - 1; i >= 0; i--) {
      const tag = tags[i];
      tag.cy = Math.min(tag.cy, edge - tag.h / 2);
      edge = tag.cy - tag.h / 2 - 2;
    }
    bounds.tags = tags;
    bounds.tagWidth = tagWidth;
    function connectTag(group, py, cy, color) {
      if (Math.abs(cy - py) < 2) return;
      group.appendChild(node('line', {x1:labelX-6,y1:py,x2:labelX,y2:cy,stroke:color,'pointer-events':'none'}));
    }
    for (let i = 0; i <= 4; i++) {
      const py = plot.y + i / 4 * plot.h;
      chart.appendChild(node('line', { x1: plot.x, y1: py, x2: plot.x + plot.w, y2: py, stroke: colors.grid, 'stroke-width': 1 }));
      if (!tags.some(tag => Math.abs(tag.cy - py) < tag.h / 2 + 6)) {
        addText(chart, labelX + 4, py + 3, axisLabels[i]);
      }
    }

    const nearestIndex = timestamp => {
      if (!candles.length || !Number.isFinite(Number(timestamp))) return -1;
      let lo=0,hi=candles.length-1;
      while(lo<hi){const mid=(lo+hi)>>1;if(Number(candles[mid].ts)<Number(timestamp))lo=mid+1;else hi=mid;}
      return lo;
    };
    if (vpOptions.visible) {
      const start=viewStart,end=Math.min(candles.length-1,viewStart+visibleCount-1);
      drawVolumeProfile(volumeProfileAt('visible',start,end),plot,y,start,end,'visible');
    }
    if (vpOptions.fixed && vpOptions.range) {
      const first=nearestIndex(vpOptions.range[0]),last=nearestIndex(vpOptions.range[1]);
      if(first>=0&&last>=0){
        const leftX=plot.x+(Math.min(first,last)-viewStart)/visibleCount*plot.w;
        const rightX=plot.x+(Math.max(first,last)+1-viewStart)/visibleCount*plot.w;
        chart.appendChild(node('rect',{x:Math.max(plot.x,leftX),y:plot.y,width:Math.max(0,Math.min(plot.x+plot.w,rightX)-Math.max(plot.x,leftX)),height:plot.h,fill:'#3b82f6',opacity:.035,'data-vp-range':''}));
        drawVolumeProfile(volumeProfileAt('fixed',Math.min(first,last),Math.max(first,last)),plot,y,Math.min(first,last),Math.max(first,last),'fixed');
      }
    }
    if(vpSelection){
      const x1=plot.x+(Math.min(vpSelection.start,vpSelection.current)-viewStart)/visibleCount*plot.w;
      const x2=plot.x+(Math.max(vpSelection.start,vpSelection.current)+1-viewStart)/visibleCount*plot.w;
      chart.appendChild(node('rect',{x:Math.max(plot.x,x1),y:plot.y,width:Math.max(0,Math.min(plot.x+plot.w,x2)-Math.max(plot.x,x1)),height:plot.h,fill:'#3b82f6',opacity:.12,stroke:'#60a5fa','stroke-dasharray':'4 3','data-vp-selection':''}));
    }


    const xzzbFormula = displayOptions.xzzb ? xzzbValues(allPlottedCandles) : null;
    for (let i = 0; i < visibleCandles.length; i++) {
      const bar = plottedCandles[i];
      const open = Number(bar.open), close = Number(bar.close), highPrice = Number(bar.high), lowPrice = Number(bar.low);
      if (![open, close, highPrice, lowPrice].every(Number.isFinite)) continue;
      const cx = x(i);
      const candleWidth = Math.max(2, Math.min(11, plot.w / visibleCount * .62));
      const color = xzzbFormula ? (xzzbFormula.colors[viewStart + i] ? '#ff0000' : '#00ff00') : close >= open ? colors.up : colors.down;
      chart.appendChild(node('line', { x1: cx, y1: y(highPrice), x2: cx, y2: y(lowPrice), stroke: color, 'stroke-width': 1.2 }));
      const topBody = Math.min(y(open), y(close));
      const bodyHeight = Math.max(1, Math.abs(y(open) - y(close)));
      chart.appendChild(node('rect', { x: cx - candleWidth / 2, y: topBody, width: candleWidth, height: bodyHeight, rx: .7, fill: color, 'data-candle-ts': bar.ts }));
    }

    if (displayOptions.averageLine && candles.length > 1) {
      const averageLineCandles = heikinAshi(candles);
      const first = Math.max(0, viewStart - 1);
      const last = Math.min(averageLineCandles.length - 1, viewStart + visibleCandles.length);
      const defs = node('defs');
      const clipId = 'average-kline-line-clip';
      const clip = node('clipPath', { id: clipId });
      clip.appendChild(node('rect', { x: plot.x, y: plot.y, width: plot.w, height: plot.h }));
      defs.appendChild(clip);
      chart.appendChild(defs);
      const group = node('g', { 'clip-path': `url(#${clipId})`, 'data-average-kline-line': '' });
      const pointX = index => x(index - viewStart);
      let outline = '';
      for (let index = first; index <= last; index++) {
        const px = pointX(index), py = y(Number(averageLineCandles[index].close));
        outline += `${outline ? ' L' : 'M'}${px.toFixed(2)},${py.toFixed(2)}`;
      }
      group.appendChild(node('path', { d: outline, fill: 'none', stroke: colors.surface, 'stroke-width': 5.5, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'pointer-events': 'none' }));
      for (let index = first + 1; index <= last; index++) {
        const previous = averageLineCandles[index - 1], current = averageLineCandles[index];
        group.appendChild(node('line', {
          x1: pointX(index - 1), y1: y(Number(previous.close)),
          x2: pointX(index), y2: y(Number(current.close)),
          stroke: Number(current.close) >= Number(current.open) ? colors.up : colors.down,
          'stroke-width': 2.4, 'stroke-linecap': 'round', 'pointer-events': 'none'
        }));
      }
      chart.appendChild(group);
    }

    const volumeValues = visibleCandles.map(bar => Math.max(0, Number(bar.volume ?? bar.vol) || 0));
    const maxVolume = Math.max(0, ...volumeValues);
    if (maxVolume > 0) {
      chart.appendChild(node('line', { x1: volumePlot.x, y1: volumePlot.y, x2: volumePlot.x + volumePlot.w, y2: volumePlot.y, stroke: colors.grid, 'stroke-width': 1 }));
      for (let i = 0; i < visibleCandles.length; i++) {
        const volume = volumeValues[i];
        if (!volume) continue;
        const bar = plottedCandles[i], color = Number(bar.close) >= Number(bar.open) ? colors.up : colors.down;
        const cx = x(i), candleWidth = Math.max(2, Math.min(11, plot.w / visibleCount * .62));
        const barHeight = Math.max(1, volume / maxVolume * (volumePlot.h - 2));
        chart.appendChild(node('rect', { x:cx-candleWidth/2, y:volumePlot.y+volumePlot.h-barHeight, width:candleWidth, height:barHeight, fill:color, opacity:.58, 'data-volume-ts':visibleCandles[i].ts }));
      }
    }

    if (displayOptions.xzzbMa) {
      for(const item of xzzbMaSeries(allPlottedCandles)){let path='';for(let i=viewStart;i<Math.min(allPlottedCandles.length,viewStart+visibleCount);i++){const value=item.values[i];if(value==null)continue;path+=`${path?' L':'M'}${x(i-viewStart).toFixed(2)},${y(value).toFixed(2)}`;}if(path)chart.appendChild(node('path',{d:path,fill:'none',stroke:item.color,'stroke-width':1.4,opacity:.9,'data-xzzb-ma':item.period}));}
    }
    if (displayOptions.structure) {
      for(const s of structure?.signals||[]){if(s.index<viewStart||s.index>=viewStart+visibleCount)continue;const cx=x(s.index-viewStart),cy=y(s.price);chart.appendChild(node('circle',{cx,cy,r:4,fill:s.up?'#facc15':'#22d3ee',stroke:'#101820','stroke-width':1}));addText(chart,cx,cy+(s.up?-8:15),s.up?'结构多':'结构空','middle',{fill:s.up?'#facc15':'#22d3ee','font-size':9,'font-weight':700});}
    }
    if (displayOptions.structureLevels && structure) {
      for(const [key,series,color] of [['high',structure.high,'#22d3ee'],['low',structure.low,'#fb7185']]){let path='',last=null;for(let i=viewStart;i<Math.min(allPlottedCandles.length,viewStart+visibleCount);i++){const value=series[i];if(value==null){last=null;continue;}const px=x(i-viewStart),py=y(value);if(last==null)path+=`M${px.toFixed(2)},${py.toFixed(2)}`;else path+=` L${px.toFixed(2)},${y(last).toFixed(2)} L${px.toFixed(2)},${py.toFixed(2)}`;last=value;}if(path)chart.appendChild(node('path',{d:path,fill:'none',stroke:color,'stroke-width':1.2,'stroke-dasharray':'3 3',opacity:.85,'data-structure-level':key}));}
    }

    const emaStyles = [
      { color: '#f0717d', width: 2 },
      { color: '#36c49a', width: 2 },
      { color: '#b08ae0', width: 2, dash: '8 8' },
      { color: '#f08a55', width: 2, dash: '8 8' }
    ];
    if (displayOptions.ema !== false) emaPeriods.forEach((period, seriesIndex) => {
      const slot = emaSlots[seriesIndex] ?? seriesIndex;
      const style = emaStyles[slot];
      if (!style) return;
      const valuesForEma = emaValues(Number(period),allPlottedCandles);
      let path = '';
      valuesForEma.slice(viewStart, viewStart + visibleCandles.length).forEach((value, index) => {
        if (value === null) return;
        path += `${path ? ' L' : 'M'}${x(index).toFixed(2)},${y(value).toFixed(2)}`;
      });
      if (path) chart.appendChild(node('path', { d: path, fill: 'none', stroke: style.color, 'stroke-width': style.width, ...(style.dash ? { 'stroke-dasharray': style.dash } : {}) }));
    });
    if(displayOptions.ema15ma50){for(const [period,values,color] of [[15,emaValues(15,allPlottedCandles),'#36a7d8'],[50,smaSeries(allPlottedCandles,50),'#d49b35']]){let path='';values.slice(viewStart,viewStart+visibleCandles.length).forEach((value,i)=>{if(value!=null)path+=`${path?' L':'M'}${x(i).toFixed(2)},${y(value).toFixed(2)}`;});if(path)chart.appendChild(node('path',{d:path,fill:'none',stroke:color,'stroke-width':2,'data-extra-ma':period}));}}

    const avwapHandle = avwapData && drawAvwap(avwapData, x, y, plot, viewStart, visibleCandles.length);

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
        const cy = planTags[key].cy;
        connectTag(group, py, cy, color);
        group.appendChild(node('rect', { x: labelX, y: cy - 10, width: tagWidth, height: 20, rx: 5, fill: color }));
        tagLine(group, cy + 3, `${label} ${formatPrice(value)}`);
        group.appendChild(node('rect', { x: plot.x, y: py - 10, width: plot.w, height: 20, fill: 'transparent', 'pointer-events': 'all' }));
        chart.appendChild(group);
      }
    }

    // Live orders belong to the current chart edge. Hide them while the user is
    // inspecting older candles, and never let distant order prices rescale candles.
    if (orders.length) {
      const sorted = orders.map(item => ({ ...item, rawY: y(item.price) })).sort((a, b) => a.rawY - b.rawY);
      for (const item of sorted) {
        const { order, side, first, second, priceText, rawY } = item;
        const clippedY = Math.max(plot.y + 5, Math.min(plot.y + plot.h - 5, rawY));
        const overlayLabel = String(order.overlayLabel || '');
        const color = overlayLabel.startsWith('止损') ? '#e2555d'
          : overlayLabel.startsWith('止盈') ? '#37cf9d'
          : side === 'buy' ? '#36b7a0' : '#e98758';
        const editableField = order.isAlgo && order.algoId
          ? (order.overlayField === 'tpTriggerPx' && overlayLabel.startsWith('止盈') ? 'tpTriggerPx'
            : order.overlayField === 'slTriggerPx' && overlayLabel.startsWith('止损') ? 'slTriggerPx' : null)
          : null;
        const editableProtection = !!editableField;
        const orderIndex = pendingOrders.indexOf(order);
        const group = node('g', { 'pointer-events': editableProtection ? 'all' : 'none', 'data-pending-order': order.ordId || '', ...(editableProtection ? {'data-edit-order':orderIndex,'data-edit-field':editableField,style:'cursor:ns-resize;touch-action:none'} : {}) });
        const offscreen = rawY < plot.y || rawY > plot.y + plot.h;
        if (!offscreen) group.appendChild(node('line', {
          x1: plot.x, y1: clippedY, x2: plot.x + plot.w, y2: clippedY,
          stroke: color, 'stroke-width': editableProtection ? 2.5 : 1.5, 'stroke-dasharray': '7 4', opacity: .95,
          ...(editableProtection ? {'data-order-stroke':'','stroke-linecap':'round'} : {})
        }));
        if(editableProtection&&!offscreen)group.appendChild(node('line',{x1:plot.x,y1:clippedY,x2:plot.x+plot.w,y2:clippedY,stroke:'transparent','stroke-width':14,'data-order-hit':'','pointer-events':'stroke'}));
        if (offscreen) {
          const direction = rawY < plot.y ? -1 : 1;
          const edgeX = plot.x + 5;
          const points = direction < 0
            ? `${edgeX - 4},${clippedY + 4} ${edgeX + 4},${clippedY + 4} ${edgeX},${clippedY - 3}`
            : `${edgeX - 4},${clippedY - 4} ${edgeX + 4},${clippedY - 4} ${edgeX},${clippedY + 3}`;
          group.appendChild(node('polygon', { points, fill: color }));
        }
        if (!item.tag) { chart.appendChild(group); continue; }
        const labelY = item.tag.cy;
        connectTag(group, clippedY, labelY, color);
        group.appendChild(node('rect', { x: labelX, y: labelY - 21, width: tagWidth, height: 42, rx: 4, fill: color }));
        tagLine(group, labelY - 9, first, {'font-weight':800});
        tagLine(group, labelY + 3, second);
        tagLine(group, labelY + 16, priceText, editableProtection ? {'data-order-price':''} : {});
        chart.appendChild(group);
      }
    }

    // Position levels are static entry prices and remain useful while reviewing
    // older candles. Unlike live orders, do not hide them when the viewport is
    // panned away from the latest candle.
    if (positionOverlays.length) {
      for (const [index, position] of positionOverlays.entries()) {
        const price = Number(position.avgPx), size = Number(position.pos);
        if (!(price > 0) || !Number.isFinite(size) || size === 0) continue;
        const direction = String(position.posSide || '').toLowerCase();
        const side = direction === 'short' || (direction !== 'long' && size < 0) ? '空' : '多';
        const rawY = y(price), clippedY = Math.max(plot.y + 5, Math.min(plot.y + plot.h - 5, rawY));
        const color = '#36b7a0';
        const group = node('g', { 'pointer-events': 'none', 'data-position-overlay': position.instId || '' });
        // Keep the position price visible even when its average entry is outside
        // the candle-derived scale. Drawing only the label made the overlay look
        // like it had disappeared on fast moves or after zooming in.
        group.appendChild(node('line', { x1:plot.x, y1:clippedY, x2:plot.x+plot.w, y2:clippedY, stroke:color, 'stroke-width':1.6, 'stroke-dasharray':'3 5', opacity:rawY >= plot.y && rawY <= plot.y + plot.h ? 1 : .8 }));
        if (rawY < plot.y || rawY > plot.y + plot.h) {
          const edgeX=plot.x+5, direction=rawY < plot.y ? -1 : 1;
          const points=direction < 0 ? `${edgeX-4},${clippedY+4} ${edgeX+4},${clippedY+4} ${edgeX},${clippedY-3}` : `${edgeX-4},${clippedY-4} ${edgeX+4},${clippedY-4} ${edgeX},${clippedY+3}`;
          group.appendChild(node('polygon',{points,fill:color}));
        }
        if (!positionTags[index]) { chart.appendChild(group); continue; }
        const labelY = positionTags[index].cy;
        connectTag(group, clippedY, labelY, color);
        group.setAttribute('aria-label', `持仓${side} 均价 ${formatPrice(price)}`);
        group.appendChild(node('rect', { x:labelX, y:labelY-15, width:tagWidth, height:30, rx:4, fill:color }));
        tagLine(group, labelY-3, `持仓${side} 均价`);
        tagLine(group, labelY+10, formatPrice(price));
        chart.appendChild(group);
      }
    }

    // Keep the anchor grabbable when it coincides with a draggable price line.
    if (avwapHandle) chart.appendChild(avwapHandle);
    const last = visibleCandles[visibleCandles.length - 1];
    const formatAxisTime = ts => { const date = new Date(Number(ts)); if (Number.isNaN(date.getTime())) return ''; const weekday = weekdayFormatter.format(date); return `${date.getFullYear()}-${String(date.getMonth()+1).padStart(2,'0')}-${String(date.getDate()).padStart(2,'0')} ${weekday}`; };
    const startTimeLabel = formatAxisTime(visibleCandles[0].ts);
    const endTimeLabel = formatAxisTime(last.ts) + ' ' + new Date(Number(last.ts)).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',hour12:false});
    addText(chart, plot.x, height - 20, startTimeLabel, 'start', { 'font-size': 8.5 });
    addText(chart, plot.x + plot.w, height - 8, endTimeLabel, 'end', { 'font-size': 8.5 });
    addText(chart, width - right / 2, 11, '价格', 'middle', { 'font-size': 9 });

    const crosshair = node('g', { 'data-crosshair': '', 'pointer-events': 'none', visibility: 'hidden' });
    crosshair.appendChild(node('line', { 'data-crosshair-v': '', x1: 0, y1: 0, x2: 0, y2: 0, stroke: colors.text, 'stroke-width': 1, 'stroke-dasharray': '3 3', opacity: .85 }));
    crosshair.appendChild(node('line', { 'data-crosshair-h': '', x1: 0, y1: 0, x2: 0, y2: 0, stroke: colors.text, 'stroke-width': 1, 'stroke-dasharray': '3 3', opacity: .85 }));
    crosshair.appendChild(node('rect', { 'data-crosshair-price-bg': '', x: 0, y: 0, width: tagWidth, height: 18, rx: 3, fill: colors.text, opacity: .92 }));
    crosshair.appendChild(node('text', { 'data-crosshair-price': '', x: 0, y: 0, fill: '#101820', 'font-size': 8, 'font-family': 'system-ui, sans-serif' }));
    crosshair.appendChild(node('rect', { 'data-crosshair-time-bg': '', x: 0, y: 0, width: 100, height: 15, rx: 3, fill: '#17212a', opacity: .95 }));
    crosshair.appendChild(node('text', { 'data-crosshair-time': '', x: 0, y: 0, fill: '#eef3f7', 'font-size': 8, 'font-family': 'system-ui, sans-serif', 'text-anchor': 'middle' }));
    crosshair.appendChild(node('rect', { 'data-crosshair-info-bg': '', x: 0, y: 0, width: 150, height: 32, rx: 4, fill: colors.surface, opacity: .18, stroke:colors.line, 'stroke-opacity':.28 }));
    crosshair.appendChild(node('text', { 'data-crosshair-info': '', x: 0, y: 0, fill: colors.paper, 'font-size': 9, 'font-family': 'system-ui, sans-serif' }));
    chart.appendChild(crosshair);
    if (crosshairPoint) updateCrosshair();

    function dragScale(event, price) {
      const rect = chart.getBoundingClientRect();
      const startY = (event.clientY - rect.top) * bounds.height / Math.max(1, rect.height);
      const priceY = bounds.y(price);
      const onTag = (event.clientX - rect.left) * bounds.width / Math.max(1, rect.width) >= labelX;
      crosshairPoint = null;
      crosshair.setAttribute('visibility', 'hidden');
      return { ...bounds, rect, offsetY: onTag && priceY >= plot.y && priceY <= plot.y + plot.h ? priceY - startY : 0 };
    }
    chart.querySelectorAll('[data-line]').forEach(group => {
      group.addEventListener('pointerdown', event => {
        if (!bounds || pointerGesture || activeLine) return;
        event.stopPropagation();
        activeLine = group.getAttribute('data-line');
        activeLinePointerId = event.pointerId;
        lineScale = dragScale(event, plan[activeLine]);
        chart.setPointerCapture?.(event.pointerId);
        event.preventDefault();
      });
    });
    chart.querySelectorAll('[data-edit-order]').forEach(group=>group.addEventListener('pointerdown',event=>{
      if(!bounds||pointerGesture||activeLine||typeof orderDragCallback!=='function')return;
      const order=pendingOrders[Number(group.getAttribute('data-edit-order'))];if(!order)return;
      event.stopPropagation();event.preventDefault();activeLine='order';activeLinePointerId=event.pointerId;activeOrder=order;activeOrderField=group.getAttribute('data-edit-field')||'slTriggerPx';activeOrderValue=null;
      lineScale=dragScale(event, order.px);
      group.__originalTransform=group.getAttribute('transform')||'';group.setPointerCapture?.(event.pointerId);chart.setPointerCapture?.(event.pointerId);
    }));
    emitViewport();
  }

  function heikinAshi(rows) {
    let previousOpen = null, previousClose = null;
    return rows.map(bar => {
      const open=Number(bar.open),high=Number(bar.high),low=Number(bar.low),close=Number(bar.close);
      const haClose=(open+high+low+close)/4;
      const haOpen=previousOpen==null?(open+close)/2:(previousOpen+previousClose)/2;
      const result={...bar,open:haOpen,close:haClose,high:Math.max(high,haOpen,haClose),low:Math.min(low,haOpen,haClose)};
      previousOpen=haOpen;previousClose=haClose;return result;
    });
  }
  function emaSeries(rows,period){const alpha=2/(period+1),out=[];let v=null;for(const row of rows){const c=Number(row.close);v=v==null?c:v+(c-v)*alpha;out.push(v);}return out;}
  function smaSeries(rows,period){const out=[];for(let i=0;i<rows.length;i++){if(i+1<period){out.push(null);continue;}let sum=0;for(let j=i-period+1;j<=i;j++)sum+=Number(rows[j].close);out.push(sum/period);}return out;}
  function partialSmaSeries(rows,period){const out=[];let sum=0;for(let i=0;i<rows.length;i++){sum+=Number(rows[i].close);if(i>=period)sum-=Number(rows[i-period].close);out.push(sum/Math.min(i+1,period));}return out;}
  function xzzbMaSeries(rows){return [[4,8,16,'#facc15'],[6,12,24,'#38bdf8'],[9,18,36,'#c084fc'],[13,26,52,'#fb923c']].map(([period,p1,p2,color])=>{const e=emaSeries(rows,period),a=partialSmaSeries(rows,p1),b=partialSmaSeries(rows,p2);return {period,color,values:e.map((value,i)=>(value+a[i]+b[i])/3)};});}
  function xzzbValues(rows){const lows=[],highs=[],a1=[],b1=[];for(let i=0;i<rows.length;i++){let lo=Infinity,hi=-Infinity;for(let j=Math.max(0,i-29);j<=i;j++){lo=Math.min(lo,Number(rows[j].low));hi=Math.max(hi,Number(rows[j].high));}lows.push(lo);highs.push(hi);const span=hi-lo,c=Number(rows[i].close);a1.push(span>0?(c-lo)/span*10000:0);b1.push(span>0?(hi-c)/span*10000:0);}const ema=(values,p)=>{let v=null;return values.map(n=>(v=v==null?n:v+(n-v)*2/(p+1)));};const a=ema(a1,2),b=ema(b1,250),e50=emaSeries(rows,50);return {colors:rows.map((r,i)=>a[i]>=b[i]&&Number(r.close)>=e50[i])};}
  function swingStructure(rows){const high=[],low=[],signals=[];let swingH=null,swingL=null,state=0;for(let i=0;i<rows.length;i++){if(i>=4){const pi=i-2,w=rows.slice(i-4,i+1),ph=Number(rows[pi].high),pl=Number(rows[pi].low);if(w.filter(r=>Number(r.high)===ph).length===1&&w.every(r=>ph>=Number(r.high)))swingH=ph;if(w.filter(r=>Number(r.low)===pl).length===1&&w.every(r=>pl<=Number(r.low)))swingL=pl;const c=Number(rows[i].close),up=swingH!=null&&c>swingH,down=swingL!=null&&c<swingL;if(up!==down&&((up?1:-1)!==state)){state=up?1:-1;signals.push({index:i,price:up?Number(rows[i].low):Number(rows[i].high),up});}}high.push(swingH);low.push(swingL);}return {high,low,signals};}

  function avwapBarAt(event) {
    if (!bounds) return null;
    const rect = chart.getBoundingClientRect(), plot = bounds.plot;
    const px = (event.clientX - rect.left) * bounds.width / Math.max(1, rect.width);
    const py = (event.clientY - rect.top) * bounds.height / Math.max(1, rect.height);
    if (px < plot.x || px >= plot.x + plot.w || py < plot.y || py > plot.y + plot.h) return null;
    return candles[bounds.viewStart + Math.floor((px - plot.x) / plot.w * bounds.visibleCount)];
  }

  chart.addEventListener('pointerdown', event => {
    if (activeAvwapPointerId != null) { event.stopImmediatePropagation(); return; }
    if (!avwapOptions.enabled || !avwapOptions.selecting || activeLine || pointerGesture || event.button !== 0) return;
    const bar = avwapBarAt(event);
    if (!bar) return;
    event.preventDefault(); event.stopImmediatePropagation();
    avwapOptions.onAnchor?.(Number(bar.ts));
  }, true);

  chart.addEventListener('pointerdown', event => {
    if (activeLine || activeAvwapPointerId != null || !bounds || event.button !== 0) return;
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
    if (activeAvwapPointerId === event.pointerId) {
      const selected = dragAnchorMs;
      activeAvwapPointerId = null; dragAnchorMs = null;
      if (event.type === 'pointerup' && selected != null) avwapOptions.onAnchor?.(selected);
      queueRender();
    }
    if (pointerGesture?.id === event.pointerId || (touchPoints.size < 2 && pointerGesture?.pinchDist)) pointerGesture = null;
    if (activeLinePointerId === event.pointerId) {
      if(event.type==='pointerup'&&activeOrder&&Number.isFinite(activeOrderValue))orderDragCallback?.(activeOrder,activeOrderValue,activeOrderField);
      if(activeOrder){const group=chart.querySelector('[data-edit-order="'+pendingOrders.indexOf(activeOrder)+'"]');if(group)group.setAttribute('transform',group.__originalTransform||'');}
      activeLine = null; activeLinePointerId = null; lineScale = null;activeOrder=null;activeOrderField=null;activeOrderValue=null;
    }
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
    if (activeAvwapPointerId === event.pointerId) {
      const bar = avwapBarAt(event);
      if (bar && dragAnchorMs !== bar.ts) { dragAnchorMs = bar.ts; queueRender(); }
      return;
    }
    if (!activeLine || activeLinePointerId !== event.pointerId || !lineScale) return;
    const ratio = (event.clientY - lineScale.rect.top) / Math.max(1, lineScale.rect.height);
    const localY = ratio * lineScale.height + lineScale.offsetY;
    const displayValue = lineScale.high - (localY - lineScale.plot.y) / lineScale.plot.h * (lineScale.high - lineScale.low);
    const value = displayOptions.reverse && lineScale.reverseAnchor > 0 ? lineScale.reverseAnchor * lineScale.reverseAnchor / displayValue : displayValue;
    if (!Number.isFinite(value)) return;
    const step = Number(tickSize);
    const snapped = step > 0 ? Math.round(value / step) * step : value;
    if(activeOrder){
      activeOrderValue=snapped;
      const origY=lineScale.y(activeOrder.px), nextY=lineScale.y(snapped);
      const group=chart.querySelector('[data-edit-order="'+pendingOrders.indexOf(activeOrder)+'"]');
      if(group){group.setAttribute('transform',(group.__originalTransform||'')+' translate(0 '+(nextY-origY)+')');const label=group.querySelector('[data-order-price]');if(label)label.textContent=formatPrice(snapped);}
      return;
    }
    if(typeof dragCallback==='function')dragCallback(activeLine, snapped);
  });

  chart.addEventListener('pointermove', event => {
    if (activeLine || activeAvwapPointerId != null || avwapOptions.selecting) return;
    const localX=event.clientX-chart.getBoundingClientRect().left;
    if(!bounds||localX<bounds.plot.x||localX>bounds.plot.x+bounds.plot.w){
      crosshairPoint=null;
      const group=chart.querySelector('[data-crosshair]');
      if(group)group.setAttribute('visibility','hidden');
      return;
    }
    crosshairPoint = { x: event.clientX, y: event.clientY };
    updateCrosshair();
  });
  chart.addEventListener('pointerleave', event => {
    if (event.pointerType === 'touch' || pointerGesture?.id === event.pointerId || touchPoints.size) return;
    crosshairPoint = null;
    const group = chart.querySelector('[data-crosshair]');
    if (group) group.setAttribute('visibility', 'hidden');
  });

  const observer = new ResizeObserver(queueRender);
  observer.observe(chart);
  window.addEventListener('qqokx-theme-change', queueRender);

  window.RRChart = {
    setAvwap(options) {
      if (!options.enabled || avwapOptions.symbol !== options.symbol || avwapOptions.stepMs !== options.stepMs) {
        if (activeAvwapPointerId != null) {
          activeAvwapPointerId = null;
          if (pendingCandles) { applyCandles(pendingCandles); pendingCandles = null; }
        }
        dragAnchorMs = null; avwapCache = null;
      }
      if (options.selecting && !avwapOptions.selecting) {
        chart.scrollIntoView({block:'nearest'});
        crosshairPoint = null;
      }
      avwapOptions = options;
      queueRender();
    },
    setDisplayOptions(options) { displayOptions = { ...displayOptions, ...(options || {}) }; queueRender(); },
    setVolumeProfileOptions(options = {}) {
      const nextKey=String(options.rangeKey||'');
      if(nextKey!==vpOptions.rangeKey){
        vpOptions.rangeKey=nextKey;vpSelection=null;vpOptions.selecting=false;vpCache.clear();
        try{const stored=nextKey?JSON.parse(localStorage.getItem(`rrVpRange:${nextKey}`)||'null'):null;vpOptions.range=Array.isArray(stored)&&stored.length===2?stored.map(Number):null;}catch(_){vpOptions.range=null;}
      }
      vpOptions.visible=Boolean(options.visible);vpOptions.fixed=Boolean(options.fixed);
      if(Object.prototype.hasOwnProperty.call(options,'selecting'))vpOptions.selecting=Boolean(options.selecting)&&vpOptions.fixed;
      vpOptions.onRange=typeof options.onRange==='function'?options.onRange:null;
      if(!vpOptions.fixed){vpOptions.selecting=false;vpSelection=null;}
      queueRender();
    },
    getVolumeProfileRange() { return vpOptions.range; },
    clearVolumeProfileRange() { persistVpRange(null); },
    startVolumeProfileSelection() { if(!vpOptions.fixed)return false;vpOptions.selecting=true;vpSelection=null;crosshairPoint=null;queueRender();return true; },
    cancelVolumeProfileSelection() { vpOptions.selecting=false;vpSelection=null;queueRender(); },
    draw(nextCandles, nextPlan, nextEmaPeriods, nextTick, onDrag, onViewportChange, orderRows, nextEmaSlots, nextPositions, nextCursorInstrument, onOrderDrag) {
      const next = Array.isArray(nextCandles) ? nextCandles : [];
      if ((pointerGesture || activeAvwapPointerId != null) && candles.length && candles !== next) pendingCandles = next;
      else applyCandles(next);
      plan = nextPlan && typeof nextPlan === 'object' ? nextPlan : null;
      pendingOrders = Array.isArray(orderRows) ? orderRows.filter(order =>
        order && ['live', 'partially_filled'].includes(String(order.state || '').toLowerCase())
      ) : [];
      positionOverlays = Array.isArray(nextPositions) ? nextPositions.filter(position => position && Number(position.avgPx) > 0 && Number(position.pos) !== 0) : [];
      cursorInstrument = nextCursorInstrument && typeof nextCursorInstrument === 'object' ? nextCursorInstrument : null;
      emaPeriods = Array.isArray(nextEmaPeriods) ? nextEmaPeriods.filter(value => Number(value) > 0) : [];
      emaSlots = Array.isArray(nextEmaSlots) ? nextEmaSlots : emaPeriods.map((_, index) => index);
      tickSize = Number(nextTick) || 0;
      dragCallback = typeof onDrag === 'function' ? onDrag : null;
      orderDragCallback = typeof onOrderDrag === 'function' ? onOrderDrag : null;
      viewportCallback = typeof onViewportChange === 'function' ? onViewportChange : null;
      queueRender();
    },
    resetViewport() { visibleCount = 120; viewStart = Math.max(0, candles.length - visibleCount); queueRender(); },
    zoom(factor) { zoomLatest(factor); }
  };

  function applyCandles(next) {
    if (candles !== next) vpCache.clear();
    if (!candles.length) viewStart = Math.max(0, next.length - visibleCount);
    else if (candles !== next) {
      const latestStart = Math.max(0, candles.length - visibleCount);
      const wasAtLatest = viewStart >= latestStart;
      const futureOffset = Math.max(0, viewStart - latestStart);
      if (wasAtLatest) viewStart = Math.max(0, next.length - visibleCount) + futureOffset;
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
