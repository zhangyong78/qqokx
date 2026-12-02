(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const top = ['BTC','ETH','SOL','XRP','BNB','DOGE','ADA','TRX','LINK','LTC'];
  const defaults = {lookback:3, atr:0.5, offset:0, rr:2, risk:100, ema:[21,55], emaPeriods:[21,55,114,233]};
  let settings = {...defaults};
  try { settings = {...defaults, ...JSON.parse(localStorage.getItem('rrClientParams') || '{}')}; } catch {}
  if (!Array.isArray(settings.emaPeriods) || settings.emaPeriods.length !== 4) settings.emaPeriods = [...defaults.emaPeriods];
  settings.emaPeriods = settings.emaPeriods.map((period, i) => Number.isInteger(+period) && +period >= 1 && +period <= 2000 ? +period : defaults.emaPeriods[i]);
  let catalog = [], symbol = 'BTC-USDT-SWAP', tf = '1H', data = null, plan = null, preview = null;
  let expanded = false, searchOpen = false, marketLoading = false, marketSeq = 0, catalogSeq = 0;
  let busyPreview = false, accountSeq = 0, last = null, requestCount = 0;
  const warmupCandles = () => Math.min(maxChartCandles, Math.max(1440, ...settings.ema.map(period => period * 6)));
  const maxChartCandles = 12000;
  let latestRequest = null;
  let historyRequest = null;
  let historyExhausted = false;
  let historyFailed = false;
  let marketQuoteUsable = false;
  const prices = ['entry','stop','target'];
  const item = () => catalog.find(row => row.instId === symbol);
  const tick = () => Number(item()?.tickSz) || 0.01;
  const decimals = () => Math.max(0, Math.min(14, (String(item()?.tickSz || '0.01').replace(/0+$/,'').split('.')[1] || '').length));
  const snap = n => +(Math.round(n/tick()) * tick()).toFixed(decimals());
  const display = n => Number.isFinite(n) ? n.toLocaleString('en-US', {maximumFractionDigits: decimals()}) : '—';
  const pending = new Map();
  window.onTradingResponse = (id, raw) => {
    const handler = pending.get(id);
    if (!handler) return;
    pending.delete(id); clearTimeout(handler.timer);
    try {
      const result = typeof raw === 'string' ? JSON.parse(raw) : raw;
      if (!result || result.ok === false || (result.code !== undefined && String(result.code) !== '0')) {
        throw new Error(result?.error || result?.message || result?.msg || 'OKX 未确认此操作');
      }
      handler.resolve(result);
    } catch (e) { handler.reject(e); }
  };
  function native(method, args={}) {
    return new Promise((resolve,reject) => {
      if (!window.AndroidTrading?.invoke) {reject(new Error('请在 Android 客户端中使用账户功能')); return;}
      const id = 'req' + (++requestCount);
      const timer = setTimeout(() => {pending.delete(id); reject(new Error('等待响应超时，请在账户页查单'));}, 90000);
      pending.set(id,{resolve,reject,timer});
      try {window.AndroidTrading.invoke(id, method, JSON.stringify(args));}
      catch(e) {clearTimeout(timer); pending.delete(id); reject(e);}
    });
  }
  function make(tag, value, cls) {
    const el=document.createElement(tag);
    if (value !== undefined) el.textContent=value;
    if (cls) el.className=cls;
    return el;
  }
  function fmtChange(n) {return Number.isFinite(n) ? (n>=0?'+':'') + n.toFixed(2)+'%' : '—';}
  function renderPairs() {
    const pairs=$('pairs'); pairs.replaceChildren();
    const rows = searchOpen ? RRMarket.search(catalog,$('search').value) : top.slice(0,expanded?10:3).map(code => catalog.find(r=>r.instId===code+'-USDT-SWAP') || {code,instId:code+'-USDT-SWAP'});
    for(const row of rows) {
      const button=make('button',undefined,'pair'+(symbol===row.instId?' active':''));
      button.dataset.inst=row.instId;
      button.append(make('strong',row.code), make('span',fmtChange(row.change),'change '+(row.change<0?'down':'up')));
      const sub = searchOpen ? (row.name && row.name!==row.code ? row.name+' · ' : '') + row.instId : (Number.isFinite(row.last)?row.last.toLocaleString('en-US',{maximumFractionDigits:10}):'—');
      button.append(make('small',sub)); button.onclick=()=>select(row.instId);
      pairs.append(button);
    }
    if (!rows.length) pairs.append(make('p',catalog.length?'没有匹配的合约':'行情目录尚未加载','empty'));
    $('morePairs').hidden=searchOpen;
    $('morePairs').textContent=expanded?'收起 ▴':'展开其余 7 个 ▾'; $('morePairs').setAttribute('aria-expanded',String(expanded));
  }
  function select(id) {
    if (id !== symbol) resetQuickPosition();
    symbol=id; searchOpen=false; $('search').hidden=true; $('search').value=''; $('searchToggle').setAttribute('aria-expanded','false'); renderPairs(); loadChart(false);
  }
  $('searchToggle').onclick=()=>{searchOpen=!searchOpen; $('search').hidden=!searchOpen; $('searchToggle').setAttribute('aria-expanded',String(searchOpen)); if(searchOpen)$('search').focus(); renderPairs();};
  $('search').oninput=renderPairs; $('morePairs').onclick=()=>{expanded=!expanded;renderPairs();};
  function paintQuote() {
    const row=item(), unit=row?.instType==='FUTURES'?'USD':'USDT';
    $('symbol').textContent=(row?.code||symbol.split('-')[0])+' / '+unit;
    $('product').textContent=row?.instType==='FUTURES'?'X-Perp':(row?.equity?'股票永续':'永续合约');
    $('price').textContent=display(data?.last); $('mark').textContent=display(data?.mark);
    $('change').textContent=fmtChange(data?.change); $('change').className=data?.change<0?'down':'up';
    $('legend').textContent=data?.candles.length?tf+'  ·  EMA '+settings.ema.join(' / '):'';
  }
  function renderPlan() {
    for(const key of prices) {
      const val=plan?.[key];
      if (document.activeElement!==$(key)) $(key).value=Number.isFinite(val)?val.toFixed(decimals()):'';
      $(key).step=String(tick()); $(key).disabled=!plan;
      $('foot'+key[0].toUpperCase()+key.slice(1)).textContent=display(val);
    }
    const valid = validPlan();
    $('preview').disabled=$('chartSubmit').disabled=!valid||busyPreview;
    $('createLong').disabled=$('createShort').disabled=!marketQuoteUsable||!data?.candles.length||!item()?.tradable||marketLoading;
    $('ticketSide').textContent=plan?(plan.side==='buy'?'买入开多':'卖出开空'):'RR 计划';
    $('rrValue').textContent=plan?(valid?'预期收益 / 风险  '+(Math.abs(plan.target-plan.entry)/Math.abs(plan.entry-plan.stop)).toFixed(2)+' R':'请核对风险金额和三个价格的位置。'):'点击 RR 多或 RR 空生成计划。';
    RRChart.draw(data?.candles || [], valid?plan:null,settings.ema,tick(),adjust,chartViewChanged);
  }
  function validPlan() {
    if (!plan || !data || !marketQuoteUsable || !item()?.tradable || !(+$('risk').value>0) || prices.some(k=>!Number.isFinite(plan[k])||plan[k]<=0)) return false;
    return plan.side==='buy' ? plan.stop<plan.entry && plan.entry<plan.target : plan.target<plan.entry && plan.entry<plan.stop;
  }
  function stopHistory() {
    historyRequest?.abort();
    historyRequest = null;
    updateHistoryStatus();
  }

  function resetHistory() {
    stopHistory();
    historyExhausted = false;
    historyFailed = false;
    RRChart.resetViewport();
  }

  function updateHistoryStatus() {
    const count = data?.candles.length ?? 0;
    const message = historyRequest ? ' · 加载历史…'
      : historyFailed ? ' · 历史暂不可用'
      : count >= maxChartCandles ? ' · 达到本次回看上限'
      : historyExhausted ? ' · 已到最早记录' : '';
    $('historyStatus').textContent = count ? '已加载 ' + count.toLocaleString() + ' 根' + message : '等待行情';
    $('olderCandles').disabled = !count || marketLoading || !!historyRequest || historyExhausted || count >= maxChartCandles;
    for (const id of ['zoomOut', 'zoomIn', 'latestCandles']) $(id).disabled = !count;
  }

  function canLoadHistory() {
    return !document.hidden && !$('marketView').hidden && !!data?.candles.length
      && !historyRequest && !historyExhausted && data.candles.length < maxChartCandles;
  }

  async function loadOlderCandles(warmup) {
    if (!canLoadHistory()) return;
    const controller = new AbortController();
    const instId = symbol, timeframe = tf;
    historyRequest = controller;
    historyFailed = false;
    updateHistoryStatus();
    try {
      do {
        const oldest = data.candles[0].ts;
        const page = await RRMarket.olderCandles(instId, timeframe, oldest, controller.signal);
        if (historyRequest !== controller) return;
        const older = page.filter(bar => bar.ts < data.candles[0].ts);
        if (!older.length) {
          historyExhausted = true;
          break;
        }
        const count = data.candles.length;
        data.candles = older.slice(-Math.min(older.length, maxChartCandles - count)).concat(data.candles);
        renderPlan();
        updateHistoryStatus();
      } while (warmup && !plan && !document.hidden && !$('marketView').hidden && data.candles.length < warmupCandles());
    } catch (error) {
      if (historyRequest === controller) historyFailed = true;
    } finally {
      if (historyRequest === controller) {
        historyRequest = null;
        updateHistoryStatus();
      }
    }
  }

  function warmHistory() {
    if (!historyFailed && !plan && data?.candles.length < warmupCandles()) loadOlderCandles(true);
  }

  function chartViewChanged(view) {
    if (!view.atLatest && view.start <= 20 && !historyFailed) loadOlderCandles(false);
  }

  function mergeRecent(previous, recent) {
    if (!previous.length || previous[previous.length - 1].ts < recent[0].ts) return recent;
    const existing = new Map(previous.map(bar => [bar.ts, bar]));
    let changed = false;
    for (const bar of recent) {
      const prior = existing.get(bar.ts);
      if (!prior || prior.closed !== bar.closed || ['open', 'high', 'low', 'close'].some(key => bar[key] !== prior[key])) {
        existing.set(bar.ts, bar);
        changed = true;
      }
    }
    return changed ? [...existing.values()].sort((a, b) => a.ts - b.ts).slice(-maxChartCandles) : previous;
  }

  async function loadChart(preserve) {
    const revision=++marketSeq, row=item(), id=symbol;
    latestRequest?.abort();
    const controller = new AbortController();
    latestRequest = controller;
    marketLoading=true; if(!preserve){data=null; plan=null; preview=null;}
    if (!preserve) {
      marketQuoteUsable = false;
      resetHistory();
    }
    updateHistoryStatus();
    if(!row){marketLoading=false; paintQuote();renderPlan();return;}
    if(!preserve) $('marketStatus').textContent='读取 '+id+' 行情…';
    paintQuote(); renderPlan();
    try {
      const timeframe = tf;
      const limit = preserve && data?.candles.length ? 30 : 300;
      const options = { limit, signal: controller.signal };
      const result=await RRMarket.chart(id,row.instType,timeframe,options);
      if(revision!==marketSeq) return;
      if(!Number.isFinite(result.last)||!result.candles.length) throw new Error('没有可用的报价或已收盘 K 线');
      if (limit === 30 && data.candles.at(-1).ts < result.candles[0].ts) {
        const wider = await RRMarket.chart(id,row.instType,timeframe,{ signal: controller.signal, includeMeta: false });
        if (revision!==marketSeq) return;
        if (!wider.candles.length) throw new Error('无法接续最新的 K 线');
        result.candles = wider.candles;
      }
      const previous = data?.candles ?? [];
      const recent = result.candles;
      if (previous.length && recent[recent.length - 1].ts < previous[previous.length - 1].ts) {
        result.candles = previous;
      } else {
        if (previous.length && previous[previous.length - 1].ts < recent[0].ts) resetHistory();
        result.candles = mergeRecent(previous, recent);
      }
      data=result;
      marketQuoteUsable = true;
      $('marketStatus').textContent='OKX · '+new Date().toLocaleTimeString()+' 更新'+(row.tradable?'':' · 此合约可查看行情');
    } catch(e) {
      if(revision!==marketSeq)return;
      marketQuoteUsable = false;
      if (!preserve) {data=null; plan=null; preview=null;}
      $('marketStatus').textContent='行情读取失败 · '+e.message;
    } finally {
      if (revision===marketSeq) {
        latestRequest=null;
        marketLoading=false;
        paintQuote();
        renderPlan();
        updateHistoryStatus();
        warmHistory();
      }
    }
  }
  async function loadCatalog() {
    const seq=++catalogSeq;
    try {const rows=await RRMarket.catalog(); if(seq!==catalogSeq)return; catalog=rows;renderPairs();await loadChart(Boolean(data));}
    catch(e){if(seq!==catalogSeq)return; $('marketStatus').textContent='目录读取失败 · '+e.message; if(!data)marketQuoteUsable=false;paintQuote();renderPlan();}
  }
  $('refresh').onclick=loadCatalog;
  document.querySelectorAll('[data-tf]').forEach(button=>button.onclick=()=>{
    tf=button.dataset.tf; document.querySelectorAll('[data-tf]').forEach(b=>b.classList.toggle('active',b===button));loadChart(false);
  });
  function createPlan(side) {
    const bars=(data?.candles||[]).filter(bar=>bar.closed!==false), n=settings.lookback;
    if(bars.length<Math.max(15,n)) {$('marketStatus').textContent='计算本计划的已收盘 K 线数量不足';return;}
    const end=bars[bars.length-1], tail=bars.slice(-n), sign=side==='buy'?1:-1;
    let atr=0;
    for(let i=bars.length-14;i<bars.length;i++){const b=bars[i], prev=bars[i-1].close;atr+=Math.max(b.high-b.low,Math.abs(b.high-prev),Math.abs(b.low-prev))/14;}
    const entry=snap(end.close), extreme=sign>0?Math.min(...tail.map(b=>b.low)):Math.max(...tail.map(b=>b.high));
    const stop=snap(extreme-sign*(atr*settings.atr+settings.offset));
    plan={side,entry,stop,target:snap(entry+sign*Math.abs(entry-stop)*settings.rr),ratio:settings.rr};
    $('risk').value=settings.risk;preview=null;renderPlan();
  }
  $('createLong').onclick=()=>createPlan('buy'); $('createShort').onclick=()=>createPlan('sell');
  function adjust(key,raw) {
    if(!plan||!Number.isFinite(raw)||raw<=0)return;
    const sign=plan.side==='buy'?1:-1;
    plan[key]=snap(raw);
    if(key==='target') {if(plan.entry!==plan.stop)plan.ratio=Math.abs(plan.target-plan.entry)/Math.abs(plan.entry-plan.stop);}
    else plan.target=snap(plan.entry+sign*Math.abs(plan.entry-plan.stop)*plan.ratio);
    preview=null; renderPlan();
  }
  prices.forEach(key=>{$(key).onchange=()=>{const value=$(key).valueAsNumber;if(Number.isFinite(value)&&value>0)adjust(key,value);else {if(plan)plan[key]=NaN;preview=null;renderPlan();} $(key).value=Number.isFinite(plan?.[key])?plan[key].toFixed(decimals()):'';};});
  $('risk').oninput=()=>{preview=null;renderPlan();}; $('mode').onchange=()=>{preview=null;};
  function summary(){ $('paramSummary').textContent='参考 '+settings.lookback+' 根 K 线 · ATR × '+settings.atr+' · 目标 '+settings.rr+' R · 每笔风险 '+settings.risk+' USDT'; }
  function editParams(){
    const f=$('paramForm');for(const key of ['lookback','atr','offset','rr','risk']) f.elements[key].value=settings[key];
    f.querySelectorAll('[name=ema]').forEach((c,i)=>{c.checked=settings.ema.includes(settings.emaPeriods[i]);f.elements['emaPeriod'+i].value=settings.emaPeriods[i];});
    $('params').showModal();
  }
  $('tradingParams').onclick=$('editParams').onclick=editParams;
  $('paramForm').onsubmit=e=>{e.preventDefault();const f=e.currentTarget;for(const k of ['lookback','atr','offset','rr','risk'])settings[k]=+f.elements[k].value;
    settings.emaPeriods=[...f.querySelectorAll('[name=emaPeriod]')].map(input=>Math.max(1,Math.min(2000,Math.floor(+input.value)||1)));
    settings.ema=[...f.querySelectorAll('[name=ema]')].flatMap((c,i)=>c.checked?[settings.emaPeriods[i]]:[]); localStorage.setItem('rrClientParams',JSON.stringify(settings));summary();$('params').close();paintQuote();renderPlan();warmHistory();};
  const panelMap={toggleLeft:'watchlist',toggleRight:'ticket',toggleBottom:'quickPositions'};
  function syncPanels(){ for(const [btn,id] of Object.entries(panelMap)) $(btn).setAttribute('aria-pressed',String(!$(id).hidden)); }
  $('ticket').hidden=window.innerWidth<980; $('watchlist').hidden=window.innerWidth<600; $('quickPositions').hidden=true;
  for(const [btn,id] of Object.entries(panelMap)) $(btn).onclick=()=>{$(id).hidden=!$(id).hidden;syncPanels();if(window.innerWidth<=700&&id!=='quickPositions'&&!$(id).hidden)$(id).scrollIntoView({block:'nearest'});};
  $('expandChart').onclick=()=>{const full=$('app').classList.toggle('full');$('expandChart').setAttribute('aria-pressed',String(full));$('expandChart').textContent=full?'退出全屏':'⛶ 全屏';};
  $('zoomOut').onclick = () => RRChart.zoom(0.8);
  $('zoomIn').onclick = () => RRChart.zoom(1.25);
  $('latestCandles').onclick = () => RRChart.resetViewport();
  $('olderCandles').onclick = () => loadOlderCandles(false);
  document.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>$(b.dataset.close).close());
  function addReview(rows) {const list=$('reviewRows');list.replaceChildren();for(const [key,val] of rows) list.append(make('dt',key),make('dd',String(val)));}
  async function review() {
    if(!validPlan()||busyPreview)return;
    const revision = credentialsRevision;
    const request={instId:symbol,side:plan.side,ordType:'limit',tdMode:$('mode').value,px:plan.entry.toFixed(decimals()),slTriggerPx:plan.stop.toFixed(decimals()),tpTriggerPx:plan.target.toFixed(decimals()),riskUsdt:$('risk').value,accountRevision:activeAccountRevision};
    busyPreview=true;preview=null;$('confirm').disabled=true;addReview([]);$('reviewStatus').textContent='读取账户模式和交易所合约规格…';$('review').showModal();renderPlan();
    try {
      if (!activeAccountName) throw new Error('请先选择 OKX 实盘账号');
      const account=await native('getStatus');
      if (revision !== credentialsRevision || !$('review').open) return;
      if(!['net_mode','long_short_mode'].includes(account.posMode))throw new Error('当前持仓模式不受支持');
      request.posSide=account.posMode==='net_mode'?'net':(request.side==='buy'?'long':'short');
      const result=await native('previewLimitOrder',request);
      if (revision !== credentialsRevision || !$('review').open) return;
      preview={...request,...result, riskUsdt:request.riskUsdt, requestedRiskUsdt:request.riskUsdt};
      addReview([['实盘账号',result.accountName || activeAccountName],['合约',request.instId],['方向 / 模式',(request.side==='buy'?'买入开多':'卖出开空')+' / '+(request.tdMode==='cross'?'全仓':'逐仓')],['委托入场',request.px],['止损 / 止盈',request.slTriggerPx+' / '+request.tpTriggerPx],['委托数量',result.sz+' 张'],['价差风险',result.riskUsdt+' USDT']]);
      $('reviewStatus').textContent='固定止盈止损以最新价触发。价差风险未计手续费和滑点。'; $('confirm').disabled=false;
    }catch(e){if (revision === credentialsRevision) $('reviewStatus').textContent=e.message;}
    finally{if (revision === credentialsRevision) {busyPreview=false;renderPlan();}}
  }
  $('chartSubmit').onclick=$('preview').onclick=review;
  $('review').addEventListener('close',()=>{preview=null;$('confirm').disabled=true;});
  $('confirm').onclick=async()=>{
    if(!preview)return;
    const revision = credentialsRevision, send = preview;
    preview=null;$('confirm').disabled=true;
    $('reviewStatus').textContent='正在打开实盘确认…';
    try{
      if(!send.previewId)throw new Error('原生预览编号缺失，请重新生成预览');
      const res=await native('submitLimitOrder',{previewId:send.previewId,accountRevision:send.accountRevision});
      if (revision !== credentialsRevision) return;
      if(res.clOrdId)last={instId:send.instId,clOrdId:res.clOrdId};
      $('review').close();plan=null;renderPlan();refreshLast(false);
    }catch(e){if (revision === credentialsRevision) $('reviewStatus').textContent=e.message+'。提交状态请在账户页核对。';}
  };
  const states={live:'待成交',partially_filled:'部分成交',filled:'已成交',canceled:'已撤销',cancelled:'已取消',canceled_by_user:'已取消',submitted:'已提交',accepted:'实盘受理',rejected:'实盘拒单',not_sent:'未发送',failed_before_send:'未发送',pending:'待核实',sending:'提交中',unknown:'结果待查',confirming:'等待本机确认'};
  function listRows(id,rows,type) {
    const list=$(id);list.replaceChildren();
    for(const row of rows) {
      const el=make('div',undefined,'account-row');el.append(make('strong',row.instId));
      const side={net:Number(row.pos)<0?'空':'多',long:'多',short:'空',buy:'买',sell:'卖'};
      el.append(make('span',type==='pos'?(side[row.posSide]||row.posSide)+' · '+row.pos+' 张 · 均价 '+(row.avgPx||'—')+' · 浮盈亏 '+(row.upl||'0'):(side[row.side]||row.side)+' · '+row.sz+' 张 · 限价 '+(row.px||'—')+' · '+(states[row.state]||row.state)));list.append(el);
    }
    if(!rows.length)list.textContent=type==='pos'?'当前无持仓':'当前无未成交委托';
  }
  let optionPositions=[];
  let optionGroupsExpanded=true;
  let optionQuotes = new Map();
  let quoteRequest = null;
  let quickRequest = null;
  let ordersRequest = null;
  let accountLoading = false;
  let credentialsRevision = 0;
  let activeAccountName = '';
  let activeAccountRevision = null;
  function showActiveAccount(name, status, revision = null) {
    activeAccountName = name;
    activeAccountRevision = revision;
    $('activeAccountBadge').textContent = name || '账号';
    $('activeAccountName').textContent = name ? '当前账号 · ' + name : status;
    $('switchAccount').setAttribute('aria-label', name ? '切换 OKX 实盘账号，当前 ' + name : '切换 OKX 实盘账号');
  }

  async function refreshActiveAccount() {
    const revision = credentialsRevision;
    try {
      const result = await native('getActiveAccount');
      if (revision !== credentialsRevision) return;
      showActiveAccount(result.configured ? result.name : '', '尚未添加账号', result.revision);
    } catch (error) {
      if (revision === credentialsRevision) showActiveAccount('', error.message);
    }
  }
  const numeric=(value)=>{const n=Number(value);return value!==''&&value!=null&&Number.isFinite(n)?n:null;};
  const numberText=(value,digits=4)=>{const n=numeric(value);return n===null?'—':n.toLocaleString('en-US',{maximumFractionDigits:digits});};
  const openPositions = response => (response.data || []).filter(row => row.instId && Math.abs(numeric(row.pos)) > 0);

  function resetQuickPosition() {
    quickRequest = null;
    $('quickRefresh').disabled = false;
    $('quickRows').textContent = '点刷新查看当前合约。';
  }

  async function refreshQuickPosition() {
    if (quickRequest) return;
    const instId = symbol;
    if (!instId.endsWith('-USDT-SWAP')) {
      $('quickRows').textContent = '请在持仓页查看该合约仓位。';
      return;
    }
    const request = {};
    quickRequest = request;
    $('quickRefresh').disabled = true;
    $('quickRows').textContent = '读取 ' + instId + ' 持仓…';
    try {
      const result = await native('getInstrumentPositions', { instId });
      if (quickRequest === request) {
        listRows('quickRows', openPositions(result).filter(row => row.instId === instId), 'pos');
      }
    } catch (error) {
      if (quickRequest === request) $('quickRows').textContent = error.message;
    } finally {
      if (quickRequest === request) {
        quickRequest = null;
        $('quickRefresh').disabled = false;
      }
    }
  }

  function syncQuoteButton() {
    $('refreshOptionQuotes').disabled = accountLoading || !!quoteRequest || !optionPositions.length;
  }

  function cancelQuoteRequest() {
    if (!quoteRequest) return;
    quoteRequest.abort();
    quoteRequest = null;
    $('optionQuoteStatus').textContent = '';
    syncQuoteButton();
  }

  async function refreshOptionQuotes() {
    if ($('refreshOptionQuotes').disabled || $('accountView').hidden) return;
    const instIds = [...new Set(optionPositions.map(row => row.instId))];
    const controller = new AbortController();
    quoteRequest = controller;
    optionQuotes = new Map();
    renderOptions();
    syncQuoteButton();
    $('optionQuoteStatus').textContent = '读取所持期权的买一、卖一…';
    try {
      const result = await RRMarket.optionQuotes(instIds, controller.signal);
      if (quoteRequest !== controller) return;
      optionQuotes = result;
      renderOptions();
      const time = new Date().toLocaleTimeString();
      $('optionQuoteStatus').textContent = result.size
        ? '盘口快照 · ' + time + ' 取回 · ' + result.size + ' / ' + instIds.length + ' 个合约'
        : '未取回盘口，请稍后重试。';
    } catch (error) {
      if (quoteRequest === controller) $('optionQuoteStatus').textContent = '盘口读取失败 · ' + error.message;
    } finally {
      if (quoteRequest === controller) {
        quoteRequest = null;
        syncQuoteButton();
      }
    }
  }

  function quoteText(price) {
    return numeric(price) > 0 ? numberText(price, 10) : '—';
  }
  function renderOptions(){
    const q=$('optionSearch').value.trim().toLocaleLowerCase();
    const direction=$('optionSide').value;
    const filtered=optionPositions.filter(row=>{
      const pos=numeric(row.pos)||0, sign=row.posSide==='short'?-1:row.posSide==='long'?1:Math.sign(pos);
      if(direction==='long'&&sign<=0)return false;
      if(direction==='short'&&sign>=0)return false;
      return !q||[row.instId,row.instId.split('-')[0],row.instId.split('-')[2]].some(v=>String(v||'').toLocaleLowerCase().includes(q));
    });
    $('optionCount').textContent=filtered.length+' / '+optionPositions.length+' 条';
    const summary=$('optionSummary');summary.replaceChildren();
    const aggregates=new Map();
    for(const row of filtered){const ccy=row.ccy||row.instId.split('-')[0], a=aggregates.get(ccy)||{delta:0,theta:0,upl:0};
      for(const [key,field] of [['delta','deltaPA'],['theta','thetaPA'],['upl','upl']]){const v=numeric(row[field]);if(v!==null)a[key]+=v;}aggregates.set(ccy,a);}
    for(const [ccy,a] of aggregates){const tile=make('div',undefined,'option-risk');tile.append(make('small',ccy+' 风险单元'),make('strong','Δ '+numberText(a.delta,5)+' · Θ '+numberText(a.theta,5)),make('span','浮盈亏 '+numberText(a.upl,5)+' '+ccy));summary.append(tile);}
    const groups=new Map();
    for(const row of filtered){const parts=row.instId.split('-'),underlying=parts[0]||'其他',expiry=parts[2]||'未分组',key=underlying+'|'+expiry;if(!groups.has(key))groups.set(key,{underlying,expiry,rows:[]});groups.get(key).rows.push(row);}
    const root=$('optionGroups');root.replaceChildren();
    if(!filtered.length){root.textContent=optionPositions.length?'没有匹配的期权持仓':'当前无期权持仓';root.classList.add('empty');return;}
    root.classList.remove('empty');const fragment=document.createDocumentFragment();
    for(const group of [...groups.values()].sort((a,b)=>a.underlying.localeCompare(b.underlying)||a.expiry.localeCompare(b.expiry))){
      const section=make('section',undefined,'option-group');const header=make('button',undefined,'option-group-head');header.type='button';header.setAttribute('aria-expanded',String(optionGroupsExpanded));
      const count=group.rows.reduce((sum,row)=>sum+Math.abs(numeric(row.pos)||0),0);
      header.append(make('strong',group.underlying+' · '+group.expiry),make('span',group.rows.length+' 个合约 · '+numberText(count,4)+' 张 '+(optionGroupsExpanded?'⌃':'⌄')));
      const body=make('div',undefined,'option-table-wrap');body.hidden=!optionGroupsExpanded;
      const table=document.createElement('table');table.className='option-table';
      const thead=document.createElement('thead'),head=document.createElement('tr');
      const labels = ['合约 / 方向','持仓张数','开仓价','标记价','期权价值','保本价','浮盈亏','已实现','Delta(PA)','Gamma(PA)','Vega(PA)','Theta(PA)'];
      if (optionQuotes.size) labels.splice(2, 0, '买一价', '卖一价');
      for (const label of labels) head.append(make('th',label));
      thead.append(head);const tbody=document.createElement('tbody');
      for(const row of group.rows){const tr=document.createElement('tr'),pos=numeric(row.pos)||0,sign=row.posSide==='short'?-1:row.posSide==='long'?1:Math.sign(pos);
        const fields=[row.instId+'\n'+(sign>0?'买入':'卖出'),numberText(Math.abs(pos),4),numberText(row.avgPx),numberText(row.markPx),numberText(row.optVal),numberText(row.bePx),numberText(row.upl),numberText(row.realizedPnl),numberText(row.deltaPA,6),numberText(row.gammaPA,7),numberText(row.vegaPA,6),numberText(row.thetaPA,7)];
        fields.forEach((value,index)=>{const td=make('td',value);if(index===0)td.className='option-contract';if((index===6||index===7)&&numeric(index===6?row.upl:row.realizedPnl)<0)td.classList.add('down');tr.append(td);});
        if (optionQuotes.size) {
          const quote = optionQuotes.get(row.instId);
          const openPrice = tr.children[2];
          for (const price of [quote?.bidPx, quote?.askPx]) {
            const cell = make('td', quoteText(price));
            if (numeric(quote?.ts) > 0) cell.title = new Date(Number(quote.ts)).toLocaleTimeString();
            tr.insertBefore(cell, openPrice);
          }
        }
        tbody.append(tr);
      }
      table.append(thead,tbody);body.append(table);header.onclick=()=>{const expanded=body.hidden;body.hidden=!expanded;optionGroupsExpanded=expanded;header.setAttribute('aria-expanded',String(expanded));header.lastChild.textContent=group.rows.length+' 个合约 · '+numberText(count,4)+' 张 '+(expanded?'⌃':'⌄');};
      section.append(header,body);fragment.append(section);
    }
    root.append(fragment);
  }
  function renderBalance(payload){
    const account=payload?.data?.[0]||{};const summary=$('accountSummary');summary.replaceChildren();
    const fields=[['总权益',account.totalEq,'USD'],['可用权益',account.availEq,'USD'],['调整后权益',account.adjEq,'USD'],['未实现盈亏',account.upl,'USD'],['初始保证金',account.imr,'USD'],['维持保证金',account.mmr,'USD']];
    for(const [label,value,unit] of fields){if(value==null||value==='')continue;const tile=make('div',undefined,'balance-metric');tile.append(make('small',label),make('strong',numberText(value,2)),make('span',unit));summary.append(tile);}
    if(!summary.childElementCount){summary.textContent='OKX 未返回权益汇总';summary.classList.add('empty');}else summary.classList.remove('empty');
    $('balanceTime').textContent=account.uTime?new Date(Number(account.uTime)).toLocaleTimeString():'本次刷新';
  }
  async function refreshLast(query){
    const revision = credentialsRevision;
    try {
      const local=await native('getLastOrder');
      if (revision !== credentialsRevision) return;
      const row=local.order||local.data?.[0]||local;
      if(!row.clOrdId){last=null;const empty='本账户尚无本机报单';$('lastOrder').textContent=empty;if(!$('marketView').hidden)$('marketStatus').textContent=empty;return;}
      last=row;
      let status=states[row.state]||row.state||'待查'; let detail=row.message||'';
      if(query && !['cancelled','canceled_by_user'].includes(row.state)){
        const response=await native('queryOrder',{instId:row.instId,clOrdId:row.clOrdId});const remote=response.data?.[0];
        if (revision !== credentialsRevision) return;
        if(remote){status=states[remote.state]||remote.state;detail='累计成交 '+(remote.accFillSz||'0')+' 张';}
      }
      const text=[row.instId,status,detail,row.clOrdId].filter(Boolean).join(' · ');
      $('lastOrder').textContent=text;
      if(!$('marketView').hidden)$('marketStatus').textContent=text;
    }catch(e){if(revision!==credentialsRevision)return;const text=(last?.clOrdId?last.clOrdId+' · ':'')+e.message;$('lastOrder').textContent=text;if(!$('marketView').hidden)$('marketStatus').textContent=text;}
  }
  let lastAccountRefreshAt=0;
  async function refreshAccount(force=false){
    if (accountLoading || (!force && Date.now() - lastAccountRefreshAt < 15000)) return;
    const seq = ++accountSeq;
    accountLoading = true;
    cancelQuoteRequest();
    syncQuoteButton();
    $('reloadAccount').disabled = true;
    $('accountStatus').textContent = '读取 OKX 持仓与权益…';
    const [positions, balance] = await Promise.allSettled([native('getPositions'), native('getAccountBalance')]);
    if (seq !== accountSeq) return;

    const rows = positions.status === 'fulfilled' ? openPositions(positions.value) : [];
    optionPositions = rows.filter(row => row.instType === 'OPTION');
    optionQuotes = new Map();
    $('optionQuoteStatus').textContent = '';
    renderOptions();
    if (positions.status === 'fulfilled') {
      listRows('positions', rows.filter(row => ['SWAP', 'FUTURES'].includes(row.instType)), 'pos');
    } else {
      $('optionGroups').textContent = positions.reason.message;
      $('positions').textContent = positions.reason.message;
    }
    if (balance.status === 'fulfilled') {
      renderBalance(balance.value);
    } else {
      $('balanceTime').textContent = '';
      $('accountSummary').textContent = '权益读取失败 · ' + balance.reason.message;
    }
    lastAccountRefreshAt = positions.status === 'fulfilled' && balance.status === 'fulfilled' ? Date.now() : 0;
    $('accountStatus').textContent = lastAccountRefreshAt
      ? 'OKX 实盘 · 更新于 ' + new Date(lastAccountRefreshAt).toLocaleTimeString()
      : '部分账户数据读取失败，请点击刷新重试。';
    accountLoading = false;
    $('reloadAccount').disabled = false;
    syncQuoteButton();
  }

  async function refreshOrders() {
    if (ordersRequest) return;
    const request = {};
    ordersRequest = request;
    $('reloadOrders').disabled = true;
    $('orders').textContent = '读取未成交委托…';
    try {
      const result = await native('getRecentOrders');
      if (ordersRequest === request) listRows('orders', result.data || [], 'order');
    } catch (error) {
      if (ordersRequest === request) $('orders').textContent = error.message;
    } finally {
      if (ordersRequest === request) {
        ordersRequest = null;
        $('reloadOrders').disabled = false;
      }
    }
  }
  $('optionSearch').oninput=renderOptions;$('optionSide').onchange=renderOptions;$('toggleOptionGroups').onclick=()=>{optionGroupsExpanded=!optionGroupsExpanded;renderOptions();};
  $('queryLast').onclick = () => refreshLast(true);
  $('reloadAccount').onclick = () => refreshAccount(true);
  $('quickRefresh').onclick = refreshQuickPosition;
  $('reloadOrders').onclick = refreshOrders;
  $('refreshOptionQuotes').onclick = refreshOptionQuotes;
  window.onTradingStateChanged = () => {
    lastAccountRefreshAt = 0;
    refreshLast(false);
  };
  window.onTradingCredentialsChanged = () => {
    credentialsRevision++;
    accountSeq++;
    accountLoading = false;
    lastAccountRefreshAt = 0;
    last = null;
    preview = null;
    plan = null;
    busyPreview = false;
    if ($('review').open) $('review').close();
    $('confirm').disabled = true;
    $('connection').disabled = false;
    $('connectionStatus').textContent = '';
    $('marketStatus').textContent = '';
    showActiveAccount('', '读取当前账号…');
    resetQuickPosition();
    cancelQuoteRequest();
    optionPositions = [];
    optionQuotes = new Map();
    renderOptions();
    $('optionQuoteStatus').textContent = '';
    $('optionCount').textContent = '—';
    for (const id of ['optionGroups', 'positions', 'accountSummary', 'lastOrder']) $(id).textContent = '等待读取';
    $('balanceTime').textContent = '';
    $('accountStatus').textContent = '';
    $('reloadAccount').disabled = false;
    ordersRequest = null;
    $('orders').textContent = '按需读取';
    $('reloadOrders').disabled = false;
    syncQuoteButton();
    renderPlan();
    refreshActiveAccount();
    if (!$('accountView').hidden) {
      refreshAccount();
      refreshLast(false);
    }
  };
  $('credentials').onclick = $('switchAccount').onclick = () => {
    if (window.AndroidTrading?.showCredentialDialog) window.AndroidTrading.showCredentialDialog();
    else $('connectionStatus').textContent = '请在 Android 客户端管理账号';
  };
  $('connection').onclick = async () => {
    const revision = credentialsRevision;
    $('connection').disabled = true;
    $('connectionStatus').textContent = '正在验证签名和账户权限…';
    try {
      const status = await native('getStatus');
      if (revision !== credentialsRevision) return;
      $('connectionStatus').textContent = '私有 API 已连接 · ' + (status.posMode === 'net_mode' ? '单向持仓' : '双向持仓') + (status.perm ? ' · 权限 ' + status.perm : '');
    } catch (error) {
      if (revision === credentialsRevision) $('connectionStatus').textContent = error.message;
    } finally {
      if (revision === credentialsRevision) $('connection').disabled = false;
    }
  };
  document.querySelectorAll('[data-tab]').forEach(b=>b.onclick=()=>{
    const next=b.dataset.tab;document.querySelectorAll('[data-tab]').forEach(n=>{if(n===b)n.setAttribute('aria-current','page');else n.removeAttribute('aria-current');});
    for(const tab of ['market','account','settings'])$(tab+'View').hidden=tab!==next;
    if (next !== 'market') stopHistory();
    else warmHistory();
    if (next === 'account') {
      refreshAccount();
      refreshLast(false);
    } else {
      cancelQuoteRequest();
    }
    window.scrollTo(0,0);
  });
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) stopHistory();
    else warmHistory();
  });
  summary();syncPanels();renderPairs();paintQuote();renderPlan();loadCatalog();
  refreshActiveAccount();
  setInterval(()=>{if(!document.hidden&&!$('marketView').hidden&&!$('review').open&&!marketLoading&&!plan&&item())loadChart(true);},30000);
})();
