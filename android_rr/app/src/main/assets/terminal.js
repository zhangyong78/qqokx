(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const tradeNav=document.querySelector('[data-tab="orderbook"]');
  try {
    const version = window.AndroidAppInfo?.getAppVersion?.();
    if (version) $('appVersion').textContent = `v${version}`;
  } catch (_) {
    // Keep the explicit Web fallback when the native bridge is unavailable.
  }
  const top = ['BTC','ETH','SOL','XRP','BNB','DOGE','ADA','TRX','LINK','LTC'];
  const defaultFavorites=[
    {instId:'BTC-USDT-SWAP',instType:'SWAP'},
    {instId:'ETH-USDT-SWAP',instType:'SWAP'},
    {instId:'SOL-USDT-SWAP',instType:'SWAP'},
    {instId:'DOGE-USDT-SWAP',instType:'SWAP'},
    {instId:'BNB-USDT-SWAP',instType:'SWAP'},
    {instId:'OKB-USDT-SWAP',instType:'SWAP'},
    {instId:'ETH-BTC',instType:'SPOT'},
    {instId:'SOL-BTC',instType:'SPOT'}
  ];
  let favorites=[];
  try {
    const savedFavorites=localStorage.getItem('rrWatchlist');
    favorites=savedFavorites===null?defaultFavorites:JSON.parse(savedFavorites);
    favorites=favorites.filter(row=>row&&typeof row.instId==='string'&&['SPOT','SWAP','FUTURES','OPTION'].includes(row.instType));
    if(savedFavorites===null)localStorage.setItem('rrWatchlist',JSON.stringify(favorites));
  } catch {}
  let watchlistMode=false, spotCatalogLoaded=false, spotCatalogLoading=false, spotCatalogError='';
  const defaults = {lookback:3, atr:0.5, offset:0, rr:2, risk:10, ema:[21,55], emaPeriods:[21,55,114,233]};
  let settings = {...defaults};
  try { settings = {...defaults, ...JSON.parse(localStorage.getItem('rrClientParams') || '{}')}; } catch {}
  if (!Array.isArray(settings.emaPeriods) || settings.emaPeriods.length !== 4) settings.emaPeriods = [...defaults.emaPeriods];
  settings.emaPeriods = settings.emaPeriods.map((period, i) => Number.isInteger(+period) && +period >= 1 && +period <= 2000 ? +period : defaults.emaPeriods[i]);
  let catalog = [], symbol = 'BTC-USDT-SWAP', tf = '1H', data = null, plan = null, preview = null;
  let equityCatalogLoaded = false, equityCatalogLoading = false, equityCatalogError = '';
  let expanded = false, searchOpen = false, marketLoading = false, marketSeq = 0, catalogSeq = 0;
  let busyPreview = false, accountSeq = 0, last = null, requestCount = 0;
  const warmupCandles = () => Math.min(maxChartCandles, Math.max(1440, ...settings.ema.map(period => period * 6)));
  const maxChartCandles = 12000;
  let latestRequest = null;
  let catalogRequest = null, publicRecoverySeq = 0, publicRecoveryRunning = false, networkRecoveryTimer = null;
  let scheduledDirectoryRefresh = false;
  let bookTimer=null, bookSeq=0, bookController=null, bookPrivateTimer=null, bookPrivateBusy=false, bookForeground=true;
  const chartCard=document.querySelector('.chart-card'), mainChartSlot=$('mainChartSlot'), bookChartSlot=$('bookChartSlot');
  let bookChartShown=false, bookChartMaximized=false;
  let bookSelection={instId:"BTC-USDT-SWAP",instType:"SWAP"};
  let bookSpec=null;
  const bookReads=new Map();
  let bookOrdersRequest=null;
  function dockChartInBook(show){
    if (!show && avwapSelecting) { avwapSelecting = false; syncAvwap(); }
    bookChartShown=!!show;
    if(bookChartShown){syncBookInstrumentToChart();bookChartSlot.append(chartCard);chartCard.hidden=false;$('bookChartPane').hidden=false;}
    else{mainChartSlot.append(chartCard);$('bookChartPane').hidden=true;}
    $('toggleBookChart').textContent=bookChartShown?'隐藏K线':'显示K线';
    $('toggleBookChart').setAttribute('aria-expanded',String(bookChartShown));
    document.getElementById('orderbookView').classList.toggle('book-chart-maximized',bookChartShown&&bookChartMaximized);
    $('bookChartMaximize').textContent=bookChartMaximized?'缩小K线':'放大K线';
    $('bookChartMaximize').setAttribute('aria-pressed',String(bookChartMaximized));
  }
  function syncBookInstrumentToChart(){
    const {instId,instType}=bookSelection;
    if(!instId)return;
    if(!catalog.some(row=>row.instId===instId))catalog.unshift({instId,instType,code:instId.split('-')[0],name:instId,tickSz:'',equity:false,tradable:false});
    if(symbol!==instId){avwapSelecting=false;resetQuickPosition();resetChartOrders();symbol=instId;renderPairs();loadChart(false);}
  }
  async function openBookInstrumentInMain(){
    const {instId,instType}=bookSelection;
    let row=catalog.find(item=>item.instId===instId);
    if(!row){
      try{const spec=(await RRMarket.productSpecs(instType,[instId]))[0];row={instId,instType,code:instId.split('-')[0],name:instId,tickSz:spec?.tickSz||'',equity:false,tradable:false};}
      catch{row={instId,instType,code:instId.split('-')[0],name:instId,tickSz:'',equity:false,tradable:false};}
      catalog=[row,...catalog.filter(item=>item.instId!==instId)];
    }
    watchlistMode=false;searchOpen=false;expanded=false;
    $('search').hidden=true;$('search').value='';renderPairs();
    if(chartCard.parentElement!==mainChartSlot)mainChartSlot.append(chartCard);
    bookChartShown=false;bookChartMaximized=false;$('bookChartPane').hidden=true;$('toggleBookChart').textContent='显示K线';$('toggleBookChart').setAttribute('aria-expanded','false');
    document.getElementById('orderbookView').classList.remove('book-chart-maximized');
    document.querySelector('[data-tab="market"]').click();
    select(instId);
  }
  $('toggleBookChart').onclick=()=>dockChartInBook(!bookChartShown);
  $('bookChartMaximize').onclick=()=>{bookChartMaximized=!bookChartMaximized;dockChartInBook(bookChartShown);};
  $('bookOpenMainChart').onclick=openBookInstrumentInMain;
  let selectedBookPosition=null;
  let historyRequest = null;
  let historyExhausted = false;
  let historyFailed = false;
  let marketQuoteUsable = false;
  let chartOrders = [];
  let chartOrderRequest = null;
  const chartDisplay = {orders:true,position:false,average:false,averageLine:false,reverse:false,ema:true,xzzb:false,xzzbMa:false,structure:false,structureLevels:false,visibleVp:false,fixedVp:false};
  try {Object.assign(chartDisplay,JSON.parse(localStorage.getItem('rrChartDisplay')||'{}'));} catch {}
  chartDisplay.orders=chartDisplay.orders!==false;
  chartDisplay.orderLabels=chartDisplay.orderLabels!==false;
  chartDisplay.position=chartDisplay.position===true;
  for (const key of ['average','averageLine','reverse','xzzb','xzzbMa','structure','structureLevels','ema15ma50','visibleVp','fixedVp']) chartDisplay[key]=chartDisplay[key]===true;
  chartDisplay.ema=chartDisplay.ema!==false;
  const avwapPrefs = {enabled:false, showName:true, showValue:true, showReference:true, showFill:true};
  const avwapAnchors = {};
  try {
    Object.assign(avwapPrefs, JSON.parse(localStorage.getItem('rrAvwapDisplay') || '{}'));
    Object.assign(avwapAnchors, JSON.parse(localStorage.getItem('rrAvwapAnchors') || '{}'));
  } catch {}
  const avwapSteps = {'5m':300000, '15m':900000, '1H':3600000, '4H':14400000, '1D':86400000, '1W':604800000};
  let avwapSelecting = false;
  function saveAvwapAnchor(ms) {
    if (ms === null) delete avwapAnchors[symbol];
    else if (Number.isFinite(ms)) avwapAnchors[symbol] = ms;
    else return;
    localStorage.setItem('rrAvwapAnchors', JSON.stringify(avwapAnchors));
    avwapSelecting = false;
    syncAvwap();
  }
  function syncAvwap() {
    const anchorMs = Number.isFinite(avwapAnchors[symbol]) ? avwapAnchors[symbol] : null;
    $('avwapDetails').hidden = !avwapPrefs.enabled;
    $('avwapPicking').hidden = !avwapSelecting;
    $('selectAvwapAnchor').disabled = !data?.candles.length;
    $('resetAvwapAnchor').disabled = anchorMs === null;
    $('avwapAnchorStatus').textContent = anchorMs === null ? '自动 · 近 100 根最低点'
      : '手动 · ' + new Date(anchorMs).toLocaleString('zh-CN',{year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});
    RRChart.setAvwap?.({...avwapPrefs, anchorMs, stepMs:avwapSteps[tf], selecting:avwapSelecting, symbol,
      onAnchor:saveAvwapAnchor, onStatus:text => { $('avwapStatus').textContent = text; }
    });
  }
  let quickPositionRows=[]; const quickPositionCache=new Map();
  const prices = ['entry','stop','target'];
  const item = () => catalog.find(row => row.instId === symbol);
  const tick = () => Number(item()?.tickSz) || (item()?.instType === 'OPTION' ? 0.000001 : 0.01);
  const decimals = () => Math.max(0, Math.min(14, (String(item()?.tickSz || (item()?.instType === 'OPTION' ? '0.000001' : '0.01')).replace(/0+$/,'').split('.')[1] || '').length));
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
  function pairProduct(row){return row.instType||(/-SWAP$/.test(row.instId)?'SWAP':'');}
  function pairDisplayName(row){const parts=String(row.instId||'').split('-'),type=pairProduct(row);return ['SWAP','SPOT','FUTURES'].includes(type)&&parts.length>=2?`${parts[0]}/${parts[1]}`:row.code||row.instId;}
  function pairProductLabel(row){return ({SWAP:'永续',SPOT:'现货',FUTURES:'交割',OPTION:'期权'})[pairProduct(row)]||'合约';}
  function renderPairs() {
    const pairs=$('pairs'); pairs.replaceChildren();
    const rows = searchOpen ? RRMarket.search(catalog,$('search').value) : watchlistMode
      ? favorites.map(favorite=>catalog.find(row=>row.instId===favorite.instId)||{...favorite,code:favorite.instId.split('-')[0],last:null,change:null})
      : top.slice(0,expanded?10:3).map(code => catalog.find(r=>r.instId===code+'-USDT-SWAP') || {code,instId:code+'-USDT-SWAP'});
    for(const row of rows) {
      const entry=make('div',undefined,'pair-entry');
      const button=make('button',undefined,'pair'+(symbol===row.instId?' active':''));
      button.dataset.inst=row.instId;
      button.title=row.instId+' · '+pairProductLabel(row);
      const name=make('div',undefined,'pair-name');name.append(make('strong',pairDisplayName(row)),make('em',pairProductLabel(row),'pair-product'));
      button.append(name, make('span',fmtChange(row.change),'change '+(row.change<0?'down':'up')));
      const sub = searchOpen ? (row.instType==='SPOT'?'现货 · ':'')+(row.name && row.name!==row.code ? row.name+' · ' : '') + row.instId : (Number.isFinite(row.last)?row.last.toLocaleString('en-US',{maximumFractionDigits:10}):row.instType==='SPOT'?'现货 · 加载报价':'—');
      button.append(make('small',sub)); button.onclick=()=>{if(!catalog.some(item=>item.instId===row.instId))catalog.push(row);select(row.instId);}; entry.append(button);
      if(searchOpen||watchlistMode){const fav=make('button',favorites.some(item=>item.instId===row.instId)?'★':'＋','pair-favorite');fav.type='button';fav.setAttribute('aria-label',favorites.some(item=>item.instId===row.instId)?'从自选移除':'加入自选');fav.onclick=event=>{event.stopPropagation();toggleFavorite(row);};entry.append(fav);}
      pairs.append(entry);
    }
    if (!rows.length) pairs.append(make('p',watchlistMode?'自选为空。点放大镜搜索永续、交割、现货或股票后，点击＋添加。':searchOpen && spotCatalogLoading?'正在加载 OKX 现货目录…':searchOpen && spotCatalogError?'现货目录读取失败 · '+spotCatalogError:searchOpen && equityCatalogLoading ? '正在加载 OKX 股票目录…' : searchOpen && equityCatalogError ? '股票目录读取失败 · '+equityCatalogError : catalog.length?'没有匹配的合约':'行情目录尚未加载','pair-empty'));
    $('morePairs').hidden=searchOpen||watchlistMode;
    $('morePairs').textContent=expanded?'收起 ▴':'展开其余 7 个 ▾'; $('morePairs').setAttribute('aria-expanded',String(expanded));
    $('sideHeading').textContent=watchlistMode?'自选':searchOpen?'搜索结果':'热门永续';
    $('toggleWatchlist').setAttribute('aria-pressed',String(watchlistMode));
  }
  function toggleFavorite(row){const exists=favorites.some(item=>item.instId===row.instId);favorites=exists?favorites.filter(item=>item.instId!==row.instId):[...favorites,{instId:row.instId,instType:row.instType}];localStorage.setItem('rrWatchlist',JSON.stringify(favorites));renderPairs();}
  function select(id) {
    if (id !== symbol) {
      avwapSelecting=false;
      resetQuickPosition();
      resetChartOrders();
    }
    symbol=id; searchOpen=false; $('search').hidden=true; $('search').value=''; $('searchToggle').setAttribute('aria-expanded','false'); renderPairs(); loadChart(false);
    refreshChartOrders();
    if (chartDisplay.position && activeAccountRevision != null) refreshQuickPosition();
  }
  const bookIsActive = () => bookForeground && !document.hidden && !$('orderbookView').hidden && !!bookSelection.instId;
  const publicMarketVisible = () => !document.hidden && (!$('marketView').hidden || (bookChartShown && !$('orderbookView').hidden));
  const bookInstrument = () => bookSelection.instId;
  const bookPositionKey = row => [row.posId,row.instType,row.instId,row.posSide,Math.sign(Number(row.pos)),row.mgnMode||row.marginMode,row.ccy].join('|');
  const bookDerivative = type => ['SWAP','FUTURES'].includes(type);
  const bookAvailable = row => {
    const position=String(row.pos||'').replace(/^-/,'');
    if(row.availPos==null||row.availPos==='')return position;
    const available=String(row.availPos).replace(/^-/,'');
    return Number(available)>Number(position)?position:available;
  };
  const bookCanClose = row => !!row&&bookDerivative(row.instType)&&
    ['isolated','cross'].includes(row.mgnMode||row.marginMode)&&Number(bookAvailable(row))>0;
  function syncBookPositionAction(){
    $('bookPositionClose').disabled=!bookCanClose(selectedBookPosition)&&!(selectedBookPosition?.instType==='OPTION'&&Number(bookAvailable(selectedBookPosition))>0);
    $('bookPositionClose').textContent=bookSelection.instType==='OPTION'?'反向限价':'平仓';
  }
  function showBookAccount(panel){
    document.querySelectorAll('[data-book-account]').forEach(button=>button.setAttribute('aria-selected',String(button.dataset.bookAccount===panel)));
    document.querySelectorAll('[data-book-panel]').forEach(section=>{section.hidden=section.dataset.bookPanel!==panel;});
  }
  document.querySelectorAll('[data-book-account]').forEach(button=>{button.onclick=()=>showBookAccount(button.dataset.bookAccount);});
  const bookInputMatches = () => $('bookProduct').value===bookSelection.instType &&
    $('plainInstId').value.trim().toUpperCase()===bookInstrument();
  const isShortPosition = row => row.posSide==='short'||(row.posSide!=='long'&&Number(row.pos)<0);
  function stopBook() {
    clearTimeout(bookTimer);
    bookTimer=null;
    bookSeq++;
    bookController?.abort();
    bookController=null;
  }
  function renderBook(data) {
    const bids=(data.bids||[]).slice(0,5),asks=(data.asks||[]).slice(0,5);
    const spec=bookSpec;
    const coinLevels=(bookSelection.instType==='SWAP'&&spec?.ctType==='linear'&&spec.ctValCcy===bookInstrument().split('-')[0]);
    const amount=level=>coinLevels?Number(level[1])*Number(spec.ctVal)*Number(spec.ctMult||1):Number(level[1]);
    const maxSize=Math.max(0,...[...bids,...asks].map(level=>amount(level)||0));
    const cells=[];
    for(let i=0;i<5;i++) {
      for(const [level,side] of [[bids[i],'buy'],[asks[i],'sell']]) {
        const price=make('button',level?.[0]||'—','book-level '+side);
        price.type='button';
        price.disabled=!level;
        price.title='点击填入限价';
        price.onclick=()=>{
          if(!bookInputMatches())return;
          $('plainOrderType').value='limit';
          syncBookOrderType();
          $('plainPrice').value=level[0];
          $('plainStatus').textContent='已填入盘口价格。';
        };
        const size=make('span',level?(coinLevels?amount(level).toPrecision(6)+' BTC':level[1]):'—','book-size '+side);
        size.style.setProperty('--depth',maxSize&&level?(100*amount(level)/maxSize)+'%':'0%');
        cells.push(price,size);
      }
    }
    $('bookRows').replaceChildren(...cells);
    const spread=bids[0]&&asks[0]?Number(asks[0][0])-Number(bids[0][0]):NaN;
    $('bookSpread').textContent=Number.isFinite(spread)?'买卖价差 '+Number(spread.toPrecision(10)):'买卖价差 —';
  }
  function syncBookOrderType() {
    const control=$('plainOrderType');
    const market=control.value==='market';
    $('plainPriceWrap').hidden=market;
    $('plainPrice').disabled=market;
    $('plainPreview').textContent=market?'预览市价委托':'预览限价委托';
  }
  $('plainOrderType').onchange=()=>{
    syncBookOrderType();
    $('plainStatus').textContent=$('plainOrderType').value==='market'?'按交易所可成交价格执行，成交价可能变动。':'点击盘口可填入限价。';
  };
  function resetPlainDraft() {
    const {instType,instId}=bookSelection;
    if($('plainReview').open)$('plainReview').close();
    $('plainPrice').value=$('plainSize').value='';
    $('plainBuy').checked=true;
    $('plainMode').options[0].disabled=instType!=='SPOT';
    $('plainMode').value=instType==='SPOT'?'cash':'cross';
    $('plainMode').disabled=!bookDerivative(instType);
    $('plainPositionModeWrap').hidden=!bookDerivative(instType);
    $('plainPositionMode').value='open';
    $('plainOrderType').value='limit';
    $('plainOrderType').options[1].disabled=instType==='OPTION';
    syncBookOrderType();
    const [base,quote]=instId.split('-');
    const priceUnit=instType==='OPTION'?(quote==='USD'?base:quote):quote?.split('_')[0];
    const sizeUnit=instType==='SPOT'||(instType==='SWAP'&&base==='BTC')?base:'张';
    $('plainPriceLabel').textContent='委托价'+(priceUnit?' · '+priceUnit:'');
    $('plainSizeLabel').textContent='数量 · '+sizeUnit;
    $('bookBidSize').textContent='买量（'+(instType==='SWAP'&&base==='BTC'?'BTC':sizeUnit)+'）';
    $('bookAskSize').textContent='卖量（'+(instType==='SWAP'&&base==='BTC'?'BTC':sizeUnit)+'）';
    $('bookPositionContext').hidden=true;
    $('bookPositionContext').textContent='';
    selectedBookPosition=null;
    syncBookPositionAction();
    const spot=instType==='SPOT';
    document.querySelector('[data-book-account=positions]').textContent=spot?'现货资产':'本合约持仓';
    document.querySelector('[data-book-panel=positions] h2').textContent=spot?'现货资产':'本合约持仓';
    $('bookPositionClose').hidden=spot;
    $('plainStatus').textContent=instId?(instType==='OPTION'?'期权支持限价买卖。':'点击盘口可填入限价。'):'请输入合约代码。';
    $('plainPreview').disabled=!instId;
  }
  function setBookInstrument(instId,instType,{allowEmpty=false,newDraft=false}={}) {
    instId=String(instId||'').trim().toUpperCase();
    const patterns={
      SPOT:/^[A-Z0-9]+-[A-Z0-9]+$/,
      SWAP:/^[A-Z0-9]+-[A-Z0-9_]+-SWAP$/,
      FUTURES:/^[A-Z0-9]+-[A-Z0-9_]+-(?:[0-9]{6}|XPERP)$/,
      OPTION:/^[A-Z0-9]+-[A-Z0-9_]+-[0-9]{6}-[0-9]+(?:\.[0-9]+)?-[CP]$/
    };
    if (instId.length>56||(!patterns[instType]?.test(instId)&&!(allowEmpty&&!instId))) {
      $('plainStatus').textContent='请输入与产品匹配的合约代码。';
      return false;
    }
    $('plainInstId').value=instId;
    $('bookProduct').value=instType;
    if(instId===bookInstrument()&&instType===bookSelection.instType){
      if(newDraft)resetPlainDraft();
      return true;
    }
    stopBook();
    stopBookPrivate();
    bookSelection={instId,instType};
    bookSpec=null;
    $('bookRows').replaceChildren();
    $('bookSpread').textContent='买卖价差 —';
    $('bookStatus').textContent=instId?'等待盘口数据…':'请先选择合约。';
    RROrders.clearTarget($('bookOrders'));
    $('bookOrders').textContent=instId?'等待读取本合约委托。':'请先选择合约。';
    $('bookPositions').textContent=instId?'等待读取本合约持仓。':'请先选择合约。';
    resetPlainDraft();
    if(bookChartShown){if(instId)syncBookInstrumentToChart();else dockChartInBook(false);}
    return true;
  }
  window.rrOpenTrade=(instId,instType,price)=>{
    if(!setBookInstrument(instId,instType,{newDraft:true}))return;
    if(Number(price)>0)$('plainPrice').value=String(price);
    tradeNav.click();
  };
  function prepareBookPosition(row,fillSize=false) {
    const currentPrice=fillSize&&bookInstrument()===row.instId&&bookInputMatches()?$('plainPrice').value:'';
    if(!setBookInstrument(row.instId,row.instType,{newDraft:true}))return false;
    const short=isShortPosition(row);
    selectedBookPosition=row;
    syncBookPositionAction();
    const context=$('bookPositionContext');
    context.textContent='已带入'+(short?'空头':'多头')+'持仓'+(Number(row.avgPx)>0?' · 均价 '+row.avgPx:'');
    context.hidden=false;
    const mode=row.mgnMode||row.marginMode;
    if(bookCanClose(row)){
      $('plainPositionMode').value='close';
      $(short?'plainBuy':'plainSell').checked=true;
      $('plainMode').value=mode;
      $('plainPrice').value=currentPrice;
      const available=bookAvailable(row);
      if(fillSize&&Number(available)>0)$('plainSize').value=available;
      $('plainStatus').textContent=$('plainSize').value?'已带入可平数量，请填写限价。':'请填写平仓限价和数量。';
    } else if(row.instType==='OPTION'){
      if(fillSize){
        $(short?'plainBuy':'plainSell').checked=true;
        $('plainPrice').value=currentPrice;
        $('plainSize').value=bookAvailable(row);
      }
      $('plainStatus').textContent='期权限价买卖可能反向开仓，请核对方向和数量。';
    } else {
      $('plainStatus').textContent='当前持仓没有可带入的平仓数量。';
    }
    return true;
  }
  window.rrOpenPositionTrade=row=>{if(prepareBookPosition(row)){showBookAccount('positions');tradeNav.click();}};
  const marketTrade=make('button','盘口交易');
  marketTrade.type='button';
  marketTrade.onclick=()=>window.rrOpenTrade(symbol,item()?.instType||'SWAP');
  document.querySelector('.trade-strip').append(marketTrade);
  async function loadBook() {
    if(!bookIsActive()||bookController)return;
    clearTimeout(bookTimer);
    const seq=bookSeq,id=bookInstrument(),controller=new AbortController();
    bookController=controller;
    let delay=1000;
    try{
      const response=await fetch('/api/v5/market/books?instId='+encodeURIComponent(id)+'&sz=5',{cache:'no-store',signal:controller.signal});
      if(!response.ok)throw new Error('HTTP '+response.status);
      const result=await response.json();
      if(seq!==bookSeq||!bookIsActive())return;
      if(result.code!=='0'||!result.data?.[0])throw new Error(result.msg||'盘口为空');
      if(!bookSpec&&RRMarket?.productSpecs){try{bookSpec=(await RRMarket.productSpecs(bookSelection.instType,[id],controller.signal))[0]||null;}catch{}}
      if(seq!==bookSeq||!bookIsActive())return;
      renderBook(result.data[0]);
      $('bookStatus').textContent='更新于 '+new Date(Number(result.data[0].ts)).toLocaleTimeString();
    }catch(error){
      if(seq===bookSeq&&error.name!=='AbortError'){
        delay=3000;
        $('bookRows').replaceChildren();
        $('bookSpread').textContent='买卖价差 —';
        $('bookStatus').textContent='盘口更新失败 · '+error.message;
      }
    }finally{
      if(bookController===controller)bookController=null;
      if(seq===bookSeq&&bookIsActive())bookTimer=setTimeout(loadBook,delay);
    }
  }
  $('bookRefresh').onclick=loadBook;
  async function readBookAccount(target,method,render,scopeInstrument=true) {
    if(!bookIsActive())return;
    const root=$(target),revision=activeAccountRevision,credentials=credentialsRevision,selection=bookSelection;
    if(revision==null||!activeAccountName){root.textContent='请先选择实盘账号。';return;}
    const key=selection.instType+':'+selection.instId+':'+credentials;
    const isCurrent=()=>bookIsActive()&&revision===activeAccountRevision&&credentials===credentialsRevision&&(!scopeInstrument||selection===bookSelection);
    if(bookReads.get(target)===key)return;
    bookReads.set(target,key);
    try{
      const args=scopeInstrument?{...selection,accountRevision:revision}:{accountRevision:revision};
      const result=await native(method,args);
      if(isCurrent())render(root,result);
    }catch(error){
      if(isCurrent()){
        root.textContent='读取失败 · '+error.message;
        if(target==='bookPositions'){
          selectedBookPosition=null;
          syncBookPositionAction();
        }
      }
    }
    finally{if(bookReads.get(target)===key)bookReads.delete(target);}
  }
  function refreshBookOrders(){
    if(!bookInstrument()||!bookIsActive()||activeAccountRevision==null||!activeAccountName)return Promise.resolve();
    if(bookOrdersRequest)return bookOrdersRequest;
    const revision=activeAccountRevision,credentials=credentialsRevision,instId=bookInstrument(),type=bookSelection.instType;
    const request=Promise.allSettled([native('getInstrumentOrders',{instId,instType:type,accountRevision:revision}),type==='SWAP'?native('getAlgoOrders',{instId,accountRevision:revision}):Promise.resolve({data:[]})]).then(results=>{
      if(revision!==activeAccountRevision||credentials!==credentialsRevision||instId!==bookInstrument())return;
      const [regular,algo]=results;if(regular.status==='rejected'&&algo.status==='rejected'){$('bookOrders').textContent='读取失败 · '+regular.reason.message;return;}
      const normal=regular.status==='fulfilled'?(regular.value.data||[]).filter(row=>row.instId===instId&&['live','partially_filled'].includes(row.state)).map(row=>({...row,instType:type})):[];
      const protections=algo.status==='fulfilled'?(algo.value.data||[]).filter(row=>row.instId===instId&&row.state==='live').map(row=>({...row,instType:type,isAlgo:true})):[];
      RROrders.renderInto($('bookOrders'),normal.concat(protections));
      if(regular.status==='rejected'||algo.status==='rejected')$('bookActionStatus').textContent='部分委托读取失败，点刷新重试。';
    }).finally(()=>{if(bookOrdersRequest===request)bookOrdersRequest=null;});
    bookOrdersRequest=request;return request;
  }
  function refreshPlainOrder(){
    return readBookAccount('plainOrderRecord','getPlainOrderStatus',(root,result)=>{
      const order=result.order;
      if(!order){root.textContent='尚无普通委托记录。';return;}
      const line=make('div',undefined,'account-row');
      line.append(make('strong',order.instId),make('span',(order.side==='buy'?'买入':'卖出')+' · '+(order.ordType==='market'?'市价':order.px||'—')+' × '+(order.sz||'—')),
        make('small',(result.pendingVerification?'结果待核实':states[order.state]||order.state)+' · '+(order.clOrdId||order.ordId||'')));
      root.replaceChildren(line);
    },false);
  }
  function refreshBookPositions(){
    if(bookSelection.instType==='SPOT')return readBookAccount('bookPositions','getSpotBookAssets',(root,result)=>{
      const details=result.data?.[0]?.details||[];
      root.replaceChildren(...bookInstrument().split('-').map(currency=>{
        const balance=details.find(row=>row.ccy===currency);
        const line=make('div',undefined,'account-row');
        line.append(make('strong',currency),make('span','可用 '+(balance?.availBal||'0')));
        return line;
      }));
    });
    return readBookAccount('bookPositions','getInstrumentPositions',(root,result)=>{
      const rows=(result.data||[]).filter(row=>row.instId===bookInstrument()&&Math.abs(Number(row.pos))>0).map(row=>({...row,instType:row.instType||bookSelection.instType}));
      if(selectedBookPosition){
        selectedBookPosition=rows.find(row=>bookPositionKey(selectedBookPosition)===bookPositionKey(row))||null;
        syncBookPositionAction();
      }
      root.classList.toggle('empty',!rows.length);
      root.replaceChildren(...rows.map(row=>{
        const isSelected=selectedBookPosition&&bookPositionKey(selectedBookPosition)===bookPositionKey(row);
        const line=make('div',undefined,'account-row book-position-row'+(isSelected?' selected':''));
        const short=isShortPosition(row);
        const select=make('button',undefined,'book-position-select');
        select.type='button';
        select.setAttribute('aria-pressed',String(!!isSelected));
        select.append(make('strong',(short?'空':'多')+' · '+String(row.pos).replace(/^-/,'')+' 张'),
          make('span','均价 '+(row.avgPx||'—')+' · 标记 '+(row.markPx||'—')),
          make('small','可用 '+bookAvailable(row)+' 张'));
        select.onclick=()=>{
          selectedBookPosition=row;
          syncBookPositionAction();
          root.querySelectorAll('.book-position-select').forEach(button=>{
            const active=button===select;
            button.setAttribute('aria-pressed',String(active));
            button.closest('.book-position-row').classList.toggle('selected',active);
          });
        };
        line.append(select);
        return line;
      }));
      if(!rows.length)root.textContent='当前合约没有持仓。';
    });
  }
  $('bookPositionClose').onclick=()=>{
    if(!selectedBookPosition||$('bookPositionClose').disabled||!bookInputMatches())return;
    const row=selectedBookPosition;
    const price=bookInputMatches()?$('plainPrice').value:'';
    if(!prepareBookPosition(row,true))return;
    $('plainPrice').value=price;
    if(bookDerivative(row.instType))$('plainStatus').textContent=price?'已带入平仓参数，沿用委托价。':'已带入平仓参数，请点选或输入限价。';
    const heading=$('plainHeading');
    heading.focus({preventScroll:true});
    const top=heading.getBoundingClientRect().top;
    if(top<0||top>innerHeight/2)window.scrollTo(0,Math.max(0,window.scrollY+top-60));
  };
  $('plainOrderRefresh').onclick=refreshPlainOrder;
  $('bookOrdersRefresh').onclick=refreshBookOrders;
  $('bookPositionRefresh').onclick=refreshBookPositions;
  const reloadBook=()=>{loadBook();pollBookPrivate();};
  $('plainInstId').onchange=()=>{if(setBookInstrument($('plainInstId').value,$('bookProduct').value))reloadBook();};
  $('plainInstId').onkeydown=event=>{if(event.key==='Enter')event.target.blur();};
  $('bookProduct').onchange=()=>{
    const type=$('bookProduct').value;
    if(type==='OPTION'||type==='FUTURES'){
      setBookInstrument('',type,{allowEmpty:true});
      $('plainInstId').focus();
      return;
    }
    const [base]=symbol.split('-');
    const id=type==='SPOT'?(item()?.instType==='SPOT'?symbol:(base+'-USDT')):
      (symbol.endsWith('-USDT-SWAP')?symbol:(base+'-USDT-SWAP'));
    if(setBookInstrument(id,type))reloadBook();
  };
  function stopBookPrivate(){clearTimeout(bookPrivateTimer);bookPrivateTimer=null;}
  async function pollBookPrivate(){
    stopBookPrivate();
    if(!bookIsActive())return;
    if(bookPrivateBusy){bookPrivateTimer=setTimeout(pollBookPrivate,500);return;}
    bookPrivateBusy=true;
    try{await Promise.all([refreshBookOrders(),refreshBookPositions(),refreshPlainOrder()]);}
    finally{
      bookPrivateBusy=false;
      if(bookIsActive()&&bookPrivateTimer===null)bookPrivateTimer=setTimeout(pollBookPrivate,15000);
    }
  }
  window.onBookForegroundChanged=visible=>{
    bookForeground=!!visible;
    if(!visible){stopBook();stopBookPrivate();if($('plainReview').open)$('plainReview').close();}
    else loadBook();
  };
  window.onPlainOrderChanged=pollBookPrivate;
  async function loadEquityCatalog() {
    if (equityCatalogLoaded) return true;
    if (equityCatalogLoading) return false;
    equityCatalogLoading = true;
    equityCatalogError = '';
    renderPairs();
    try {
      const rows = await RRMarket.equities();
      const known = new Set(catalog.map(row => row.instId));
      catalog = catalog.concat(rows.filter(row => !known.has(row.instId)));
      equityCatalogLoaded = true;
      return true;
    } catch (error) {
      equityCatalogError = error.message || '网络请求失败';
      return false;
    } finally {
      equityCatalogLoading = false;
      renderPairs();
    }
  }
  async function loadSpotCatalog() {
    if(spotCatalogLoaded)return true;
    if(spotCatalogLoading)return false;
    spotCatalogLoading=true;spotCatalogError='';renderPairs();
    try{
      const rows=await RRMarket.spotCatalog(),known=new Set(catalog.map(row=>row.instId));
      catalog=catalog.concat(rows.filter(row=>!known.has(row.instId)));spotCatalogLoaded=true;return true;
    }catch(error){spotCatalogError=error.message||'网络请求失败';return false;}
    finally{spotCatalogLoading=false;renderPairs();}
  }
  $('toggleWatchlist').onclick=()=>{watchlistMode=!watchlistMode;searchOpen=false;$('search').hidden=true;$('search').value='';renderPairs();};
  $('searchToggle').onclick=()=>{searchOpen=!searchOpen; $('search').hidden=!searchOpen; $('searchToggle').setAttribute('aria-expanded',String(searchOpen)); if(searchOpen){watchlistMode=false;$('search').focus();loadEquityCatalog();loadSpotCatalog();} renderPairs();};
  $('search').oninput=renderPairs; $('morePairs').onclick=()=>{expanded=!expanded;renderPairs();};
  function paintQuote() {
    const row=item(), unit=row?.instType==='FUTURES'?'USD':'USDT';
    const quoteCcy=row?.instType==='SPOT'?symbol.split('-')[1]||'USDT':unit;
    const option=row?.instType==='OPTION';
    $('symbol').textContent=option?symbol:(row?.code||symbol.split('-')[0])+' / '+quoteCcy;
    $('product').textContent=option?'期权 · 标记价':row?.instType==='SPOT'?'现货':row?.instType==='FUTURES'?'X-Perp':row?.equity?'股票永续':'永续合约';
    marketTrade.hidden=!row||!['SPOT','SWAP','FUTURES','OPTION'].includes(row.instType);
    $('price').textContent=display(option?data?.mark:data?.last);
    $('marketMetaLabel').textContent=option?'最新价':'标记价格';
    $('mark').textContent=display(option?data?.last:data?.mark);
    $('change').textContent=fmtChange(data?.change); $('change').className=data?.change<0?'down':'up';
    const activeStudies=[];
    if(chartDisplay.ema!==false&&settings.ema.length)activeStudies.push('EMA '+settings.ema.join(' / '));
    if(chartDisplay.ema15ma50)activeStudies.push('EMA15 / MA50');
    $('legend').textContent=data?.candles.length?[tf,...activeStudies].join('  ·  '):'';
  }
  function renderPlan() {
    for(const key of prices) {
      const val=plan?.[key];
      if (document.activeElement!==$(key)) $(key).value=Number.isFinite(val)?val.toFixed(decimals()):'';
      $(key).step=String(tick()); $(key).disabled=!plan;
      $('foot'+key[0].toUpperCase()+key.slice(1)).textContent=display(val);
    }
    const valid = validPlan();
    const triggerMode=$('rrOrderType').value==='trigger';
    $('ticketTitle').textContent=triggerMode?'计划委托':'限价委托';$('entryLabel').textContent=triggerMode?'触发价格':'委托入场价';$('preview').textContent=$('chartSubmit').textContent=triggerMode?'预览计划委托':'预览限价单';$('triggerLimitField').hidden=!triggerMode;if(triggerMode&&plan&&document.activeElement!==$('triggerLimit'))$('triggerLimit').value=Number.isFinite(plan.triggerLimit)?plan.triggerLimit.toFixed(decimals()):'';
    $('preview').disabled=$('chartSubmit').disabled=!valid||busyPreview;
    $('createLong').disabled=$('createShort').disabled=!marketQuoteUsable||!data?.candles.length||!item()?.tradable||marketLoading;
    $('ticketSide').textContent=plan?(plan.side==='buy'?'买入开多':'卖出开空'):'RR 计划';
    $('rrValue').textContent=plan?(valid?'预期收益 / 风险  '+(Math.abs(plan.target-plan.entry)/Math.abs(plan.entry-plan.stop)).toFixed(2)+' R'+(triggerMode?' · 触发限价，数量按较不利价格估算':''):'请核对风险金额和价格位置。'):'点击 RR 多或 RR 空生成计划。';
    let rrSummary=$('rrChartSummary');
    if(!rrSummary){rrSummary=make('p','','status');rrSummary.id='rrChartSummary';rrSummary.style.margin='8px 16px';$('footEntry').closest('.chart-foot').after(rrSummary);}
    if(valid){const risk=Number($('risk').value),ratio=Math.abs(plan.target-plan.entry)/Math.abs(plan.entry-plan.stop);rrSummary.textContent='盈亏比 '+ratio.toFixed(2)+' R · 预计盈利 ≈ '+(risk*ratio).toFixed(2)+' USDT · 预计亏损 ≈ '+risk.toFixed(2)+' USDT（按风险金额估算，未计手续费和滑点）';rrSummary.hidden=false;}else{rrSummary.hidden=true;rrSummary.textContent='';}
    RRChart.setDisplayOptions(chartDisplay);
    syncVolumeProfile();
    syncAvwap();
    RRChart.draw(data?.candles || [], valid?plan:null,settings.ema,tick(),adjust,chartViewChanged,chartDisplay.orders?chartOrders:[],settings.ema.map(period=>settings.emaPeriods.indexOf(period)),chartDisplay.position?currentChartPositions():[],item()?.instType==='OPTION'?{type:'OPTION',family:data?.underlyingFamily,reference:data?.underlyingRef}:null,(order,price,field)=>RROrders.beginChartProtection(order,price,activeAccountRevision,field));
  }
  function currentChartPositions(){const cache=quickPositionCache.get(String(activeAccountRevision)+'/'+symbol);const rows=cache?cache.rows:positionSnapshot;return rows.filter(row=>row.instId===symbol&&Number(row.avgPx)>0&&Number(row.pos)!==0);}
  function validPlan() {
    const trigger=$('rrOrderType').value==='trigger';
    if (!plan || !data || !marketQuoteUsable || !item()?.tradable || !(+$('risk').value>0) || !Number.isFinite(plan.entry)||!Number.isFinite(plan.stop)||plan.entry<=0||plan.stop<=0||(!trigger&&(!Number.isFinite(plan.target)||plan.target<=0))||(trigger&&(!Number.isFinite(plan.triggerLimit)||plan.triggerLimit<=0))) return false;
    if(trigger&&(plan.side==='buy'?plan.triggerLimit>=plan.entry:plan.triggerLimit<=plan.entry))return false;
    return plan.side==='buy' ? plan.stop<plan.entry && (trigger||plan.entry<plan.target) : (trigger||plan.target<plan.entry) && plan.entry<plan.stop;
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
        const page = await RRMarket.olderCandles(instId, timeframe, oldest, controller.signal, item()?.instType);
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
    if (marketQuoteUsable && !historyFailed && !plan && data?.candles.length < warmupCandles()) loadOlderCandles(true);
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
      if (!prior || prior.closed !== bar.closed || ['open', 'high', 'low', 'close', 'volume', 'avwapVolume'].some(key => !Object.is(bar[key],prior[key]))) {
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
    if(!row){marketLoading=false; paintQuote();renderPlan();return false;}
    if(!preserve) $('marketStatus').textContent='读取 '+id+' 行情…';
    paintQuote(); renderPlan();
    try {
      if (row.instType === 'OPTION' && !(Number(row.tickSz) > 0)) {
        const spec=(await RRMarket.productSpecs('OPTION',[id],controller.signal))[0];
        if(revision!==marketSeq)return;
        if(spec?.tickSz){row.tickSz=spec.tickSz;renderPairs();}
      }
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
      return true;
    } catch(e) {
      if(revision!==marketSeq)return false;
      marketQuoteUsable = false;
      if (!preserve) {data=null; plan=null; preview=null;}
      $('marketStatus').textContent='行情读取失败 · '+e.message;
      return false;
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
    catalogRequest?.abort();
    const controller=new AbortController(),seq=++catalogSeq;
    catalogRequest=controller;
    try {
      const rows=await RRMarket.catalog(controller.signal);
      if(seq!==catalogSeq)return false;
      const extras=catalog.filter(row=>['FUTURES','SPOT','OPTION'].includes(row.instType));
      catalog=rows.concat(extras.filter(row=>!rows.some(item=>item.instId===row.instId)));
      renderPairs();
      await loadChart(Boolean(data));
      return seq===catalogSeq&&marketQuoteUsable;
    } catch(e) {
      if(seq!==catalogSeq)return false;
      $('marketStatus').textContent='目录读取失败 · '+e.message;
      if(!data)marketQuoteUsable=false;
      paintQuote();renderPlan();
      return false;
    } finally {
      if(catalogRequest===controller)catalogRequest=null;
    }
  }
  async function recoverPublicMarket(reason='网络恢复',refreshDirectory=false) {
    const seq=++publicRecoverySeq;
    if(catalogRequest){catalogRequest.abort();catalogRequest=null;++catalogSeq;}
    latestRequest?.abort();
    if(latestRequest){latestRequest=null;++marketSeq;marketLoading=false;}
    historyRequest?.abort();historyRequest=null;updateHistoryStatus();
    if(!publicMarketVisible()){publicRecoveryRunning=false;return;}
    publicRecoveryRunning=true;
    try {
      marketQuoteUsable=false;
      paintQuote();renderPlan();
      $('marketStatus').textContent=reason+'，正在恢复公开行情…';
      const delays=[1000,2000,4000,8000];
      let needsDirectory=refreshDirectory||!catalog.length||!item();
      for(let attempt=0;attempt<5;attempt++) {
        if(seq!==publicRecoverySeq||!publicMarketVisible())return;
        if(attempt>0)$('marketStatus').textContent='公开行情读取失败，'+(attempt+1)+' / 5 次自动重试…';
        const recovered=needsDirectory?await loadCatalog():await loadChart(Boolean(data));
        if(seq!==publicRecoverySeq)return;
        if(recovered) {
          const optional=[];
          if(favorites.some(row=>row.instType==='SPOT'&&!spotCatalogLoaded))optional.push(loadSpotCatalog());
          if(favorites.some(row=>row.instType==='FUTURES'&&!equityCatalogLoaded))optional.push(loadEquityCatalog());
          if((await Promise.all(optional)).every(Boolean))return;
        }
        needsDirectory=!catalog.length||!item();
        if(attempt<delays.length)await new Promise(resolve=>setTimeout(resolve,delays[attempt]));
      }
      if(seq===publicRecoverySeq&&publicMarketVisible()) {
        $('marketStatus').textContent+=' · 暂无可用行情，将继续自动重试，也可点“刷新”';
      }
    } finally {
      if(seq===publicRecoverySeq)publicRecoveryRunning=false;
    }
  }
  function schedulePublicRecovery(reason='网络恢复',refreshDirectory=false) {
    scheduledDirectoryRefresh=scheduledDirectoryRefresh||refreshDirectory;
    clearTimeout(networkRecoveryTimer);
    networkRecoveryTimer=setTimeout(()=>{
      const forceDirectory=scheduledDirectoryRefresh;
      scheduledDirectoryRefresh=false;
      recoverPublicMarket(reason,forceDirectory);
    },250);
  }
  $('refresh').onclick = () => {schedulePublicRecovery('手动刷新',true);refreshChartOrders(true);};
  window.onAndroidNetworkChanged=()=>schedulePublicRecovery('网络已恢复');
  document.querySelectorAll('[data-tf]').forEach(button=>button.onclick=()=>{
    tf=button.dataset.tf; avwapSelecting=false; document.querySelectorAll('[data-tf]').forEach(b=>b.classList.toggle('active',b===button));loadChart(false);
  });
  function createPlan(side) {
    if(plan?.side===side){plan=null;preview=null;if($('review').open)$('review').close();$('entry').value=$('stop').value=$('target').value='';renderPlan();return;}
    const bars=(data?.candles||[]).filter(bar=>bar.closed!==false), n=settings.lookback;
    if(bars.length<Math.max(15,n)) {$('marketStatus').textContent='计算本计划的已收盘 K 线数量不足';return;}
    const end=bars[bars.length-1], tail=bars.slice(-n), sign=side==='buy'?1:-1;
    let atr=0;
    for(let i=bars.length-14;i<bars.length;i++){const b=bars[i], prev=bars[i-1].close;atr+=Math.max(b.high-b.low,Math.abs(b.high-prev),Math.abs(b.low-prev))/14;}
    const entry=snap(end.close), extreme=sign>0?Math.min(...tail.map(b=>b.low)):Math.max(...tail.map(b=>b.high));
    const stop=snap(extreme-sign*(atr*settings.atr+settings.offset));
    plan={side,entry,triggerLimit:snap(entry+(side==='buy'?-1:1)*tick()),stop,target:snap(entry+sign*Math.abs(entry-stop)*settings.rr),ratio:settings.rr};
    $('risk').value=settings.risk;preview=null;renderPlan();
  }
  $('createLong').onclick=()=>createPlan('buy'); $('createShort').onclick=()=>createPlan('sell');
  $('rrOrderType').onchange=()=>{preview=null;renderPlan();};
  $('triggerLimit').onchange=()=>{if(!plan)return;const value=$('triggerLimit').valueAsNumber;plan.triggerLimit=Number.isFinite(value)&&value>0?snap(value):NaN;preview=null;renderPlan();};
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
  function editParams() {
    const form = $('paramForm');
    for (const key of ['lookback', 'atr', 'offset', 'rr', 'risk']) form.elements[key].value = settings[key];
    form.querySelectorAll('[name=emaPeriod]').forEach((field, index) => {
      field.value = settings.emaPeriods[index];
    });
    form.querySelectorAll('[name=ema]').forEach((field, index) => {
      field.checked = settings.ema.includes(settings.emaPeriods[index]);
    });
    if (!$('params').open) $('params').showModal();
  }
  const editParamsButton=$('editParams');
  if(editParamsButton) editParamsButton.onclick=editParams;
  $('paramForm').onsubmit=e=>{e.preventDefault();const f=e.currentTarget;for(const k of ['lookback','atr','offset','rr','risk'])settings[k]=+f.elements[k].value;
    settings.emaPeriods=[...f.querySelectorAll('[name=emaPeriod]')].map(input=>Math.max(1,Math.min(2000,Math.floor(+input.value)||1)));
    settings.ema=[...f.querySelectorAll('[name=ema]')].flatMap((c,i)=>c.checked?[settings.emaPeriods[i]]:[]); localStorage.setItem('rrClientParams',JSON.stringify(settings));summary();$('params').close();paintQuote();renderPlan();warmHistory();};
  const panelMap={toggleLeft:'watchlist',toggleRight:'ticket',toggleBottom:'quickPositions'};
  function syncPanels(){ for(const [btn,id] of Object.entries(panelMap)) $(btn).setAttribute('aria-pressed',String(!$(id).hidden)); $('marketView').classList.toggle('panels-collapsed',$('watchlist').hidden&&$('ticket').hidden); $('marketView').classList.toggle('ticket-hidden',$('ticket').hidden); $('marketView').classList.toggle('watchlist-hidden',$('watchlist').hidden); }
  syncPanels();
  function enablePositionOverlay(){chartDisplay.position=true;$('showPositionOverlay').checked=true;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));}
  for(const [btn,id] of Object.entries(panelMap)) $(btn).onclick=()=>{$(id).hidden=!$(id).hidden;syncPanels();if(id==='quickPositions'&&!$(id).hidden){enablePositionOverlay();refreshQuickPosition();}};
  $('showOrdersOverlay').checked=chartDisplay.orders;
  const orderLabelsButton = $('toggleOrderLabels');
  function syncOrderLabelsButton() {
    orderLabelsButton.hidden = !$('showOrdersOverlay').checked;
    orderLabelsButton.textContent = chartDisplay.orderLabels ? '隐藏委托标签' : '显示委托标签';
  }
  $('showOrdersOverlay').addEventListener('change', syncOrderLabelsButton);
  orderLabelsButton.onclick = () => {
    chartDisplay.orderLabels = !chartDisplay.orderLabels;
    localStorage.setItem('rrChartDisplay', JSON.stringify(chartDisplay));
    RRChart.setDisplayOptions(chartDisplay);
    syncOrderLabelsButton();
  };
  syncOrderLabelsButton();
  $('showPositionOverlay').checked=chartDisplay.position;
  const displayInputs={average:'showAverageCandles',averageLine:'showAverageKlineLine',reverse:'showReverseCandles',ema:'showEmaLines',ema15ma50:'showEma15Ma50',xzzb:'showXzzb',xzzbMa:'showXzzbMa',structure:'showStructure',structureLevels:'showStructureLevels'};
  for(const [key,id] of Object.entries(displayInputs)){const input=$(id);input.checked=chartDisplay[key];input.onchange=()=>{chartDisplay[key]=input.checked;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));RRChart.setDisplayOptions(chartDisplay);};}
  RRChart.setDisplayOptions(chartDisplay);
  const vpRangeKey=()=>`${symbol}|${tf}`;
  function syncVolumeProfile(){
    const visible=$('showVisibleVp').checked,fixed=$('showFixedVp').checked;
    RRChart.setVolumeProfileOptions({visible,fixed,rangeKey:vpRangeKey(),onRange:range=>{
      $('drawVpRange').setAttribute('aria-pressed','false');
      $('drawVpRange').textContent='画区间';
      $('vpRangeStatus').textContent=range?'已选定区间':'尚未选择区间';
    }});
    $('drawVpRange').disabled=!fixed;
    if($('drawVpRange').getAttribute('aria-pressed')!=='true')$('vpRangeStatus').textContent=RRChart.getVolumeProfileRange()?'已选定区间':fixed?'尚未选择区间':'';
  }
  $('showVisibleVp').checked=chartDisplay.visibleVp;
  $('showFixedVp').checked=chartDisplay.fixedVp;
  $('showVisibleVp').onchange=()=>{chartDisplay.visibleVp=$('showVisibleVp').checked;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));syncVolumeProfile();};
  $('showFixedVp').onchange=()=>{chartDisplay.fixedVp=$('showFixedVp').checked;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));if(!chartDisplay.fixedVp){RRChart.cancelVolumeProfileSelection();$('drawVpRange').setAttribute('aria-pressed','false');$('drawVpRange').textContent='画区间';}syncVolumeProfile();};
  $('drawVpRange').onclick=()=>{
    if(!$('showFixedVp').checked){$('showFixedVp').checked=true;chartDisplay.fixedVp=true;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));syncVolumeProfile();}
    const active=$('drawVpRange').getAttribute('aria-pressed')==='true';
    if(active){RRChart.cancelVolumeProfileSelection();$('drawVpRange').setAttribute('aria-pressed','false');$('drawVpRange').textContent='画区间';syncVolumeProfile();return;}
    if(RRChart.startVolumeProfileSelection()){$('drawVpRange').setAttribute('aria-pressed','true');$('drawVpRange').textContent='拖动选区间';$('vpRangeStatus').textContent='在图表上拖动选择K线范围';document.querySelector('.chart-display-settings').open=false;}
  };
  $('showOrdersOverlay').onchange=()=>{chartDisplay.orders=$('showOrdersOverlay').checked;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));if(chartDisplay.orders)refreshChartOrders(true);else{chartOrderRequest=null;chartOrders=[];$('chartOrdersStatus').textContent='';renderPlan();}};
  $('showPositionOverlay').onchange=()=>{chartDisplay.position=$('showPositionOverlay').checked;localStorage.setItem('rrChartDisplay',JSON.stringify(chartDisplay));renderPlan();if(chartDisplay.position)refreshQuickPosition(true);};
  const avwapInputs = {enabled:'showAvwap', showName:'avwapShowName', showValue:'avwapShowValue',
    showReference:'avwapShowReference', showFill:'avwapShowFill'};
  for (const [key,id] of Object.entries(avwapInputs)) {
    const input = $(id);
    input.checked = avwapPrefs[key];
    input.onchange = () => {
      avwapPrefs[key] = input.checked;
      localStorage.setItem('rrAvwapDisplay', JSON.stringify(avwapPrefs));
      if (!avwapPrefs.enabled) avwapSelecting = false;
      syncAvwap();
    };
  }
  $('selectAvwapAnchor').onclick = () => {
    avwapSelecting = true;
    document.querySelector('.chart-display-settings').open = false;
    syncAvwap();
  };
  $('cancelAvwapAnchor').onclick = () => { avwapSelecting = false; syncAvwap(); };
  $('resetAvwapAnchor').onclick = () => saveAvwapAnchor(null);
  syncAvwap();
  $('expandChart').onclick=()=>{const full=$('app').classList.toggle('full');$('expandChart').setAttribute('aria-pressed',String(full));$('expandChart').textContent=full?'退出全屏':'⛶ 全屏';};
  $('zoomOut').onclick = () => RRChart.zoom(0.8);
  $('zoomIn').onclick = () => RRChart.zoom(1.25);
  $('latestCandles').onclick = () => RRChart.resetViewport();
  $('olderCandles').onclick = () => loadOlderCandles(false);
  document.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>$(b.dataset.close).close());
  function addReview(rows) {const list=$('reviewRows');list.replaceChildren();for(const [key,val] of rows) list.append(make('dt',key),make('dd',String(val)));}
  let plainPreview=null;
  $('plainReview').addEventListener('close',()=>{plainPreview=null;$('plainConfirm').disabled=true;});
  $('plainPreview').onclick=async()=>{
    const revision=activeAccountRevision, credentials=credentialsRevision, selection=bookSelection;
    const {instType,instId}=selection, side=$('plainSell').checked?'sell':'buy', tdMode=$('plainMode').value;
    const px=$('plainPrice').value,sz=$('plainSize').value,ordType=$('plainOrderType').value,market=ordType==='market';
    if(!bookIsActive()||$('plainPreview').disabled)return;
    if(revision==null||!activeAccountName){$('plainStatus').textContent='请先选择实盘账号。';return;}
    if(!bookInputMatches()){
      $('plainStatus').textContent='请先选定交易合约。';return;
    }
    if(market&&instType==='OPTION')return;
    if(!(Number(sz)>0&&(market||Number(px)>0))){$('plainStatus').textContent=market?'请输入有效数量。':'请输入有效委托价和数量。';return;}
    const derivative=bookDerivative(instType);
    const intent=derivative?$('plainPositionMode').value:'open';
    let orderSize=Number(sz),coinSize=null;
    if(instType==='SWAP'&&instId.startsWith('BTC-')){
      if(!bookSpec||bookSpec.ctType!=='linear'||bookSpec.ctValCcy!=='BTC'){$('plainStatus').textContent='尚未取得 BTC 合约面值，请刷新盘口后重试。';return;}
      const face=Number(bookSpec.ctVal)*Number(bookSpec.ctMult||1),lot=Number(bookSpec.lotSz);
      if(face>0&&lot>0){orderSize=Math.floor((orderSize/face+1e-10)/lot)*lot;coinSize=orderSize*face;if(!(orderSize>=Number(bookSpec.minSz))){$('plainStatus').textContent='BTC 数量折算后低于最小委托量 '+bookSpec.minSz+' 张。';return;}}
    }
    const args={...selection,side,tdMode,ordType,sz:String(orderSize),intent,accountRevision:revision};
    if(!market)args.px=px;
    const current=()=>bookIsActive()&&revision===activeAccountRevision&&credentials===credentialsRevision&&selection===bookSelection&&$('plainReview').open;
    plainPreview=null;
    $('plainPreview').disabled=true;
    $('plainConfirm').disabled=true;
    $('plainReviewRows').replaceChildren();
    $('plainReviewStatus').textContent='正在核对账户和合约规格…';
    $('plainReview').showModal();
    try{
      if(derivative){
        const status=await native('getStatus');
        if(!current())return;
        if(!['net_mode','long_short_mode'].includes(status.posMode))throw new Error('未取得账户持仓模式');
        args.posSide=status.posMode==='net_mode'?'net':intent==='close'?(side==='buy'?'short':'long'):(side==='buy'?'long':'short');
      }
      const result=await native('previewPlainLimitOrder',args);
      if(!current())return;
      if(!result.previewId||result.accountRevision!==revision)throw new Error('委托预览与当前账户不匹配');
      plainPreview={id:result.previewId,revision,selection};
      const confirmedCoin=coinSize??(instType==='SPOT'?Number(result.sz):null);
      const rows=[['实盘账号',result.accountName||activeAccountName],['合约',instId],['方向',side==='buy'?'买入':'卖出'],
        ['模式',({cash:'现货',cross:'全仓',isolated:'逐仓'})[tdMode]],['委托类型',market?'市价':'限价'],['数量',confirmedCoin!==null?confirmedCoin.toPrecision(8)+' BTC ('+result.sz+' 张)':result.sz+' 张']];
      if(!market)rows.push(['限价',result.px]);
      if(derivative)rows.push(['持仓动作',intent==='close'?'平仓':'开仓']);
      if(instType==='OPTION')rows.push(['期权买卖','成交可能改变持仓方向']);
      for(const [label,value] of rows)$('plainReviewRows').append(make('dt',label),make('dd',String(value)));
      $('plainReviewStatus').textContent='请核对订单，下一步打开系统确认。';
      $('plainConfirm').disabled=false;
    }catch(error){if(current())$('plainReviewStatus').textContent=error.message;}
    finally{if(selection===bookSelection&&credentials===credentialsRevision)$('plainPreview').disabled=!selection.instId;}
  };
  $('plainConfirm').onclick=async()=>{
    if(!plainPreview||!bookIsActive())return;
    const send=plainPreview;
    if(send.revision!==activeAccountRevision||send.selection!==bookSelection)return;
    plainPreview=null;
    $('plainConfirm').disabled=true;
    $('plainReviewStatus').textContent='正在打开系统确认…';
    try{
      const result=await native('submitPlainLimitOrder',{previewId:send.id,accountRevision:send.revision});
      if(send.revision===activeAccountRevision&&result.awaitingNativeConfirmation&&$('plainReview').open)$('plainReview').close();
    }catch(error){$('plainReviewStatus').textContent=error.message;}
  };
  async function review() {
    if(!validPlan()||busyPreview)return;
    const revision = credentialsRevision;
    const triggerMode=$('rrOrderType').value==='trigger';
    if(triggerMode&&!symbol.endsWith('-USDT-SWAP')){$('rrValue').textContent='计划委托的 RR 风险计算目前支持 USDT 线性永续';return;}
    const request={instId:symbol,side:plan.side,ordType:triggerMode?'trigger':'limit',tdMode:$('mode').value,px:plan.entry.toFixed(decimals()),triggerPx:plan.entry.toFixed(decimals()),orderPx:(Number.isFinite(plan.triggerLimit)?plan.triggerLimit:plan.entry+(plan.side==='buy'?-1:1)*tick()).toFixed(decimals()),slTriggerPx:plan.stop.toFixed(decimals()),tpTriggerPx:Number.isFinite(plan.target)?plan.target.toFixed(decimals()):'',riskUsdt:$('risk').value,accountRevision:activeAccountRevision};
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
      addReview([['实盘账号',result.accountName || activeAccountName],['合约',request.instId],['委托方式',triggerMode?'计划委托 · 最新价触发 · FOK限价':'普通限价'],['方向 / 模式',(request.side==='buy'?'买入开多':'卖出开空')+' / '+(request.tdMode==='cross'?'全仓':'逐仓')],[triggerMode?'触发价格':'委托入场',triggerMode?result.triggerPx:request.px],...(triggerMode?[['触发后 FOK 限价',result.orderPx]]:[]),['止损 / 止盈',request.slTriggerPx+' / '+(request.tpTriggerPx||'未设置')],['委托数量',result.coinQty+' '+result.coinCcy+' ('+result.sz+' 张)'],['止损价差',result.riskDistance+' USDT'],['价差风险',result.riskUsdt+' USDT']]);
      $('reviewStatus').textContent=triggerMode?'止损在触发单中必设，止盈可选。风险按触发价和限价中更不利的价格估算。':'固定止盈止损以最新价触发。价差风险未计手续费和滑点。'; $('confirm').disabled=false;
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
      $('review').close();plan=null;renderPlan();refreshLast(false);if(send.instId===symbol)refreshChartOrders(true);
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
  let quickRequest = null;
  let ordersRequest = null;
  let accountLoading = false;
  let credentialsRevision = 0;
  let positionSnapshot = [];
  let positionDetailsRequest = null;
  let positionSpecsRequest = null;
  let lastPositionDetailsKey = '';
  let lastPositionDetailsAt = 0;
  let optionOpeningCache = null;
  let activeAccountName = '';
  let activeAccountRevision = null;
  function showActiveAccount(name, status, revision = null) {
    const accountChanged=activeAccountRevision!=null&&revision!=null&&activeAccountRevision!==revision;
    activeAccountName = name;
    activeAccountRevision = revision;
    if(accountChanged)window.RRAccountHistory?.reset();
    if(bookIsActive())pollBookPrivate();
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
      if (result.configured) {
        if (!$('accountView').hidden) refreshOrders();
        else refreshChartOrders();
        if (chartDisplay.position) refreshQuickPosition();
      }
    } catch (error) {
      if (revision === credentialsRevision) showActiveAccount('', error.message);
    }
  }
  const numeric=(value)=>{const n=Number(value);return value!==''&&value!=null&&Number.isFinite(n)?n:null;};
  const numberText=(value,digits=4)=>{const n=numeric(value);return n===null?'—':n.toLocaleString('en-US',{maximumFractionDigits:digits});};
  const openPositions = response => (response.data || []).filter(row => row.instId && Math.abs(numeric(row.pos)) > 0);
  function positionDetailsKey(rows=positionSnapshot){return [credentialsRevision,activeAccountRevision,...rows.map(row=>`${row.instId}:${row.posSide}:${row.mgnMode}:${row.pos}:${row.avgPx}:${row.cTime}:${row.uTime}`).sort()].join('/');}
  window.rrReadPositionSnapshot=()=>positionSnapshot;

  async function loadOptionOpeningFills(rows, accountRevision, signal) {
    const byInstrument=new Map();
    for(const row of rows.filter(row=>row.instType==='OPTION'&&Number(row.cTime)>0)){
      const prior=byInstrument.get(row.instId);
      if(!prior||Number(row.cTime)<Number(prior.cTime))byInstrument.set(row.instId,row);
    }
    const options=[...byInstrument.values()];
    const key=[credentialsRevision,accountRevision,...options.map(row=>`${row.instId}:${row.cTime}:${row.uTime}:${row.pos}`).sort()].join('/');
    if(optionOpeningCache?.key===key&&Date.now()-optionOpeningCache.at<60000)return optionOpeningCache.fills;
    const fills=new Map();
    await Promise.all(options.map(async row=>{
      let after=''; const items=[];
      try {
        for(let page=0;page<10&&!signal.aborted;page++){
          const result=await native('getHistoryFills',{accountRevision,instType:'OPTION',instId:row.instId,limit:100,...(after?{after}: {})});
          if(signal.aborted||accountRevision!==activeAccountRevision)return;
          const batch=Array.isArray(result.items)?result.items:[];
          items.push(...batch);
          if(!result.hasMore||batch.some(fill=>Number(fill.fillTime)<Number(row.cTime)-1))break;
          if(!result.nextCursor||result.nextCursor===after)break;
          after=result.nextCursor;
        }
        if(!signal.aborted)fills.set(row.instId,items);
      } catch { /* Missing history leaves the original-value cells empty. */ }
    }));
    if(!signal.aborted&&accountRevision===activeAccountRevision&&fills.size===options.length)
      optionOpeningCache={key,at:Date.now(),fills};
    return fills;
  }

  function resetQuickPosition() {
    quickPositionRows = [];
    $('quickRefresh').disabled = false;
    $('quickRows').textContent = '点刷新查看当前合约。';
    renderPlan();
  }

  async function refreshQuickPosition(force=false) {
    const instId = symbol;
    if (!instId.endsWith('-USDT-SWAP')) {
      $('quickRows').textContent = '请在持仓页查看该合约仓位。';
      return;
    }
    const accountRevision=activeAccountRevision,cacheKey=String(accountRevision)+'/'+instId,cached=quickPositionCache.get(cacheKey);
    if(!force&&cached&&Date.now()-cached.at<15000){quickPositionRows=cached.rows;listRows('quickRows',quickPositionRows,'pos');renderPlan();return;}
    if (quickRequest) {if(quickRequest.instId!==instId)quickRequest.nextInstId=instId;return;}
    const request = {instId,accountRevision,nextInstId:''};
    quickRequest = request;
    $('quickRefresh').disabled = true;
    $('quickRows').textContent = '读取 ' + instId + ' 持仓…';
    try {
      const result = await native('getInstrumentPositions', { instId, accountRevision });
      const rows=openPositions(result).filter(row => row.instId === instId);
      if(accountRevision===activeAccountRevision)quickPositionCache.set(cacheKey,{rows,at:Date.now()});
      if (quickRequest === request && symbol===instId && accountRevision===activeAccountRevision) {quickPositionRows=rows;listRows('quickRows',quickPositionRows,'pos');renderPlan();}
    } catch (error) {
      if (quickRequest === request && symbol===instId && accountRevision===activeAccountRevision) $('quickRows').textContent = error.message;
    } finally {
      if (quickRequest === request) {
        quickRequest = null;
        $('quickRefresh').disabled = false;
        const next=request.nextInstId||symbol;if(chartDisplay.position&&next===symbol&&activeAccountRevision!=null&&next!==instId)refreshQuickPosition();
      }
    }
  }

  function cancelPositionDetails() {
    if (!positionDetailsRequest) return;
    positionDetailsRequest.abort();
    positionDetailsRequest = null;
    $('refreshPositionDetails').disabled = accountLoading || !positionSnapshot.length;
    $('positionTableStatus').textContent = '盘口与扩展估值按需刷新。';
  }
  function cancelPositionSpecs() {
    positionSpecsRequest?.abort();
    positionSpecsRequest = null;
  }
  async function loadPositionSpecs(rows, seq, revision, accountRevision) {
    if (!rows.length) return;
    cancelPositionSpecs();
    const controller = new AbortController(), snapshot = rows;
    positionSpecsRequest = controller;
    const idsByType = new Map();
    for (const row of rows) {
      if (!row.instId || !['OPTION','SWAP','FUTURES'].includes(row.instType)) continue;
      if (!idsByType.has(row.instType)) idsByType.set(row.instType, []);
      idsByType.get(row.instType).push(row.instId);
    }
    try {
      const batches = await Promise.all([...idsByType].map(([type, ids]) => RRMarket.productSpecs(type, ids, controller.signal)));
      if (positionSpecsRequest !== controller || seq !== accountSeq || revision !== credentialsRevision || accountRevision !== activeAccountRevision || positionSnapshot !== snapshot || controller.signal.aborted) return;
      const instruments = new Map(batches.flat().map(spec => [spec.instId, spec]));
      RRPositionTable.setDetails({ instruments });
    } catch { /* Keep the table's explicit 张 fallback when public specifications are unavailable. */ }
    finally { if (positionSpecsRequest === controller) positionSpecsRequest = null; }
  }

  function renderBalance(payload){
    const account=payload?.data?.[0]||{};const summary=$('accountSummary');summary.replaceChildren();
    const fields=[['总权益',account.totalEq],['可用权益',account.availEq],['调整后权益',account.adjEq],['未实现盈亏',account.upl],['初始保证金',account.imr],['维持保证金',account.mmr]];
    for(const [label,value] of fields){if(value==null||value==='')continue;const tile=make('div',undefined,'balance-metric');tile.append(make('small',label),make('strong',numberText(value,2)));summary.append(tile);}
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
        const response='trigger'===row.ordType?await native('getTriggerOrderStatus',{instId:row.instId,algoClOrdId:row.clOrdId,accountRevision:activeAccountRevision}):await native('queryOrder',{instId:row.instId,clOrdId:row.clOrdId});const remote=response.order||response.data?.[0];
        if (revision !== credentialsRevision) return;
        if(remote){status=states[remote.phase]||states[remote.state]||remote.phase||remote.state;detail='trigger'===row.ordType?'触发委托状态 '+status:('累计成交 '+(remote.accFillSz||'0')+' 张');}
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
    cancelPositionDetails();
    cancelPositionSpecs();
    $('refreshPositionDetails').disabled = true;
    $('reloadAccount').disabled = true;
    $('accountStatus').textContent = '读取 OKX 持仓与权益…';
    const [positions, balance] = await Promise.allSettled([native('getPositions'), native('getAccountBalance')]);
    if (seq !== accountSeq) return;

    const rows = positions.status === 'fulfilled' ? openPositions(positions.value) : [];
    positionSnapshot = rows.filter(row => ['OPTION', 'SWAP', 'FUTURES'].includes(row.instType));
    lastPositionDetailsKey='';
    lastPositionDetailsAt=0;
    RRPositionTable.setDetails({});
    RRPositionTable.render(positionSnapshot);
    $('positionTableStatus').textContent = positionSnapshot.length ? '盘口与扩展估值按需刷新。' : '';
    $('refreshPositionDetails').disabled = !positionSnapshot.length;
    if (positions.status === 'fulfilled') loadPositionSpecs(positionSnapshot, seq, credentialsRevision, activeAccountRevision);
    if (positions.status === 'rejected') $('positionTable').textContent = positions.reason.message;
    renderPlan();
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
    if(!$('accountView').hidden&&positionSnapshot.length)maybeRefreshPositionDetails();
  }

  function maybeRefreshPositionDetails(force=false){
    if(accountLoading||!positionSnapshot.length||$('accountView').hidden||document.hidden)return;
    const key=positionDetailsKey();
    if(!force&&key===lastPositionDetailsKey&&Date.now()-lastPositionDetailsAt<15000)return;
    refreshPositionDetails(force);
  }
  async function refreshPositionDetails(force=false) {
    if (positionDetailsRequest || accountLoading || !positionSnapshot.length || $('accountView').hidden || document.hidden) return;
    const controller = new AbortController(), revision = credentialsRevision, accountRevision = activeAccountRevision, snapshot = positionSnapshot;
    const detailsKey=positionDetailsKey(snapshot);
    positionDetailsRequest = controller;
    $('refreshPositionDetails').disabled = true;
    $('positionTableStatus').textContent = '按需读取盘口与合约估值…';
    try {
      const fillsPromise=loadOptionOpeningFills(snapshot,accountRevision,controller.signal);
      const details = await RRMarket.positionDetails(snapshot, controller.signal, async families => (await native('getPositionFees',{families,accountRevision})).fees);
      if (positionDetailsRequest !== controller || revision !== credentialsRevision || accountRevision !== activeAccountRevision || document.hidden || $('accountView').hidden || positionSnapshot !== snapshot) return;
      RRPositionTable.setDetails(details);
      const optionFills=await fillsPromise;
      if (positionDetailsRequest !== controller || revision !== credentialsRevision || accountRevision !== activeAccountRevision || document.hidden || $('accountView').hidden || positionSnapshot !== snapshot) return;
      RRPositionTable.setDetails({...details,optionFills});
      lastPositionDetailsKey=detailsKey;
      lastPositionDetailsAt=Date.now();
      const partial = details.partial;
      $('positionTableStatus').textContent = (details.feeStatus?.length ? details.feeStatus.slice(0,3).join('；')+'。' : '') + (partial ? '盘口或估值部分缺失，已显示可用数据。' : '盘口与估值已更新 · '+new Date().toLocaleTimeString());
    } catch (error) {
      if (positionDetailsRequest === controller && revision === credentialsRevision) $('positionTableStatus').textContent = '盘口与估值读取失败 · '+error.message;
    } finally {
      if (positionDetailsRequest === controller) {positionDetailsRequest=null;$('refreshPositionDetails').disabled=!positionSnapshot.length;}
    }
  }

  function resetChartOrders() {
    chartOrderRequest = null;
    chartOrders = [];
    $('chartOrdersStatus').textContent = '';
  }

  async function refreshChartOrders(force = false) {
    if (document.hidden || $('marketView').hidden) return;
    if (!chartDisplay.orders) {$('chartOrdersStatus').textContent='';return;}
    if (activeAccountRevision == null || !activeAccountName) {$('chartOrdersStatus').textContent='请先配置 OKX 实盘账号';return;}
    if (!symbol.endsWith('-USDT-SWAP')) {$('chartOrdersStatus').textContent='当前品种不支持委托叠加';return;}
    if (chartOrderRequest) {
      if (force) chartOrderRequest.refreshAgain = true;
      return;
    }
    const instId = symbol;
    const request = {refreshAgain:false};
    chartOrderRequest = request;
    $('chartOrdersStatus').textContent='读取当前委托…';
    try {
      const [result,algo] = await Promise.allSettled([native('getInstrumentOrders', {instId, accountRevision:activeAccountRevision}),native('getAlgoOrders', {instId, accountRevision:activeAccountRevision})]);
      if (chartOrderRequest !== request) return;
      if(result.status==='rejected'&&algo.status==='rejected')throw new Error('读取失败');
      const regular=result.status==='fulfilled'?(result.value.data||[]).filter(row => row.instId === instId && ['live','partially_filled'].includes(row.state) && Number(row.px) > 0):[];
      const algos=algo.status==='fulfilled'?(algo.value.data||[]).filter(row=>row.instId===instId&&row.state==='live').flatMap(row=>[['tpTriggerPx','止盈','tpTriggerPxType'],['slTriggerPx','止损','slTriggerPxType'],['triggerPx','触发','triggerPxType']].filter(([field])=>Number(row[field])>0).map(([field,label,priceType])=>({...row,isAlgo:true,ordId:row.algoId+':'+field,overlayField:field,px:row[field],overlayLabel:label+' '+(row[priceType]||'last'),accFillSz:'0',sz:row.sz||''}))):[];
      let face=null,ccy='';
      try{const spec=(await RRMarket.productSpecs('SWAP',[instId]))[0];if(spec?.ctType==='linear'&&spec.ctValCcy===instId.split('-')[0]){face=Number(spec.ctVal)*Number(spec.ctMult||1);ccy=spec.ctValCcy;}}catch{}
      chartOrders=[...regular.map(row=>({...row,...(face>0?{coinQty:(Number(row.sz)-Number(row.accFillSz||0))*face,coinCcy:ccy}:{})})),...algos];
      $('chartOrdersStatus').textContent = (chartOrders.length ? '委托线 ' + chartOrders.length + ' 条 · 止盈/止损线可拖动预览' : '当前品种暂无未成交委托')+(result.status==='rejected'||algo.status==='rejected'?' · 部分读取失败':'');
      renderPlan();
    } catch (error) {
      if (chartOrderRequest !== request) return;
      chartOrders = [];
      $('chartOrdersStatus').textContent = '委托暂未核实';
      renderPlan();
    } finally {
      if (chartOrderRequest === request) {
        chartOrderRequest = null;
        if (request.refreshAgain) refreshChartOrders();
      }
    }
  }

  async function refreshOrders(force = false) {
    if (document.hidden || $('accountView').hidden || window.RRAccountHistory?.isHistory() || activeAccountRevision == null || !activeAccountName) return;
    if (ordersRequest) {
      if (force) ordersRequest.refreshAgain = true;
      return;
    }
    const request = {refreshAgain:false};
    ordersRequest = request;
    $('reloadOrders').disabled = true;
    $('ordersStatus').textContent = '读取 OKX 委托…';
    try {
      const begin = new Date().setHours(0, 0, 0, 0);
      const [result,algo] = await Promise.allSettled([native('getTodayOrders', {begin, accountRevision:activeAccountRevision}),native('getAlgoOrders', {accountRevision:activeAccountRevision})]);
      if (ordersRequest !== request) return;
      if(result.status==='rejected'&&algo.status==='rejected')throw new Error('委托读取失败');
      RROrders.render([...(result.status==='fulfilled'?result.value.data||[]:[]),...(algo.status==='fulfilled'?(algo.value.data||[]).map(row=>({...row,isAlgo:true})):[])]);
      $('ordersStatus').textContent = result.status==='rejected'||algo.status==='rejected'||result.value?.partial ? '部分委托未取回，点刷新可重试。' : '';
    } catch (error) {
      if (ordersRequest === request) $('ordersStatus').textContent = error.message;
    } finally {
      if (ordersRequest === request) {
        ordersRequest = null;
        $('reloadOrders').disabled = false;
        if (request.refreshAgain) refreshOrders();
      }
    }
  }
  $('queryLast').onclick = () => refreshLast(true);
  $('reloadAccount').onclick = () => refreshAccount(true);
  $('refreshPositionDetails').onclick = () => maybeRefreshPositionDetails(true);
  $('quickRefresh').onclick = () => {enablePositionOverlay();refreshQuickPosition(true);};
  $('reloadOrders').onclick = () => refreshOrders(true);
  function refreshOrderViews() {
    refreshChartOrders(true);
    refreshOrders(true);
    if (!$('accountView').hidden) RROrders.refreshFollow();
  }
  RROrders.init({native, changed:refreshOrderViews, context:() => ({accountRevision:activeAccountRevision, accountName:activeAccountName})});
  window.RRAccountHistory?.init(native,()=>({accountRevision:activeAccountRevision,credentialsRevision,accountName:activeAccountName}),()=>{
    if(!$('accountView').hidden){refreshAccount();maybeRefreshPositionDetails();refreshLast(false);refreshOrders();RROrders.refreshFollow();}
  });
  window.onTradingStateChanged = () => {
    lastAccountRefreshAt = 0;
    refreshLast(false);
    refreshOrderViews();
  };
  window.onOrderFollowChanged = () => {
    if (!document.hidden && !$('accountView').hidden) RROrders.refreshFollow();
  };
  window.onOrderActionResult = (revision, message) => {
    if (revision === activeAccountRevision) {
      RROrders.setStatus(message);
      if(bookIsActive())refreshBookOrders();
    }
  };
  window.onTradingCredentialsChanged = () => {
    credentialsRevision++;
    stopBook();
    plainPreview=null;
    resetPlainDraft();
    for(const id of ['bookOrders','bookPositions','plainOrderRecord'])$(id).textContent='账户已变化，等待读取。';
    resetChartOrders();
    cancelPositionDetails();
    cancelPositionSpecs();
    optionOpeningCache = null;
    positionSnapshot = [];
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
    RRPositionTable.render([]);
    RRPositionTable.setDetails({});
    for (const id of ['positionTable', 'accountSummary', 'lastOrder']) $(id).textContent = '等待读取';
    $('positionTableStatus').textContent=''; $('refreshPositionDetails').disabled=true;
    $('balanceTime').textContent = '';
    $('accountStatus').textContent = '';
    $('reloadAccount').disabled = false;
    ordersRequest = null;
    RROrders.reset();
    window.RRAccountHistory?.reset();
    $('ordersStatus').textContent = '';
    $('reloadOrders').disabled = false;
    renderPlan();
    refreshActiveAccount();
    if (!$('accountView').hidden && !window.RRAccountHistory?.isHistory()) {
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
    if (avwapSelecting) { avwapSelecting = false; syncAvwap(); }
    const next=b.dataset.tab;document.querySelectorAll('[data-tab]').forEach(n=>{if(n===b)n.setAttribute('aria-current','page');else n.removeAttribute('aria-current');});
    if(!$('orderbookView').hidden&&next!=='orderbook'&&chartCard.parentElement===bookChartSlot){mainChartSlot.append(chartCard);$('bookChartPane').hidden=true;document.getElementById('orderbookView').classList.remove('book-chart-maximized');}
    if(next==='orderbook'&&bookChartShown)dockChartInBook(true);
    for(const tab of ['market','orderbook','account','settings','options','volatility'])$(tab+'View').hidden=tab!==next;
    if (next !== 'market') stopHistory(); else warmHistory();
    if(next==='orderbook'){loadBook();pollBookPrivate();} else {stopBook();stopBookPrivate();}
    if (next === 'account') {
      if(window.RRAccountHistory?.isHistory()){
        // History records are loaded only when their subview is opened or manually refreshed.
      } else {
        refreshAccount();
        maybeRefreshPositionDetails();
        refreshLast(false);
        refreshOrders();
        RROrders.refreshFollow();
      }
    } else {
      cancelPositionDetails();
      cancelPositionSpecs();
      if (next === 'market') {refreshChartOrders();schedulePublicRecovery('返回行情页');}
    }
    window.scrollTo(0,0);
  });
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      stopHistory();
      stopBook();
      stopBookPrivate();
      cancelPositionDetails();
      cancelPositionSpecs();
    } else {
      warmHistory();
      if(!$('orderbookView').hidden&&bookForeground){loadBook();pollBookPrivate();}
      if(publicMarketVisible())schedulePublicRecovery('应用返回前台');
      refreshOrderViews();
    }
  });
  summary();syncPanels();renderPairs();paintQuote();renderPlan();recoverPublicMarket('应用启动',true);if(favorites.some(row=>row.instType==='SPOT'))loadSpotCatalog();if(favorites.some(row=>row.instType==='FUTURES'))loadEquityCatalog();
  refreshActiveAccount();
  setInterval(() => {
    if (publicMarketVisible()) {
      if(!publicRecoveryRunning) {
        if (!marketQuoteUsable || !item()) recoverPublicMarket('行情轮询恢复',!item());
        else if (!$('review').open && !marketLoading && item()) loadChart(true);
      }
      if (chartDisplay.orders && chartOrders.length) refreshChartOrders();
    }
  }, 30000);
})();
