'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const assets = path.join(__dirname, '..', 'app', 'src', 'main', 'assets');
const read = name => fs.readFileSync(path.join(assets, name), 'utf8');

test('option position profit percentage uses OKX ratio and falls back to PnL over initial margin', () => {
  const context = { window: {} };
  vm.runInNewContext(read('position-metrics.js'), context);
  const build = context.window.RRPositionMetrics.build;
  const fromExchange = build({ instId:'BTC-USD-261225-73000-P', instType:'OPTION', pos:'1', upl:'-0.00083112', uplRatio:'-0.3778', imr:'0.0022' });
  const fallback = build({ instId:'BTC-USD-261225-73000-P', instType:'OPTION', pos:'1', upl:'0.0057906', imr:'0.005987' });
  const swap = build({ instId:'BTC-USDT-SWAP', instType:'SWAP', pos:'1', upl:'10', imr:'2' });
  assert.equal(fromExchange.uplRatio, -0.3778);
  assert.ok(Math.abs(fallback.uplRatio - (0.0057906 / 0.005987)) < 1e-12);
  assert.equal(swap.uplRatio, null);
  assert.match(read('position-table.js'), /key==='upl'&&m\.uplRatio!=null\?text\+' \('\+\(Number\(m\.uplRatio\)\*100\)\.toFixed\(2\)\+'%\)'/);
});

test('position formatting keeps stablecoin precision and trims USD suffixes', () => {
  const table = read('position-table.js');
  assert.match(table, /unit === 'USDT'/);
  assert.ok(table.includes("['marketValue','avgPx'].includes(key) && unit === 'USD'"));
  assert.ok(table.includes("+(unit==='USD'?'':(unit?' '+unit:''))"));
});

test('Fold4 responsive layout shares a 680px narrow breakpoint and BTC position precision', () => {
  const css = read('mobile-client.css'), positionCss = read('position-table.css'), terminal = read('terminal.js'), table = read('position-table.js');
  assert.match(css, /@media \(max-width:680px\)/);
  assert.match(css, /\.workspace \{[^}]*grid-template-columns:minmax\(0,clamp\(144px,18vw,208px\)\) minmax\(0,1fr\) minmax\(0,clamp\(205px,22vw,310px\)\)/);
  assert.match(css, /\.page \{[^}]*min-width:0[^}]*grid-template-columns:minmax\(0,1fr\)/);
  assert.match(positionCss, /\.position-table-scroll[^}]*overflow:auto/);
  assert.match(css, /\.account-summary[^}]*overflow:visible/);
  assert.doesNotMatch(css, /overflow-x\s*:\s*hidden/);
  assert.match(css, /grid-template-columns:repeat\(3,minmax\(0,1fr\)\);grid-template-rows:repeat\(2,minmax\(0,1fr\)\)/);
  assert.doesNotMatch(terminal, /scrollIntoView/);
  assert.match(table, /unit === 'BTC' && \['positionSize','marketValue'\]\.includes\(key\).*maximumFractionDigits:4/);
  assert.match(table, /unit === 'USDT'.*minimumFractionDigits:2,maximumFractionDigits:2/);
});

test('account equity fits six values in one unfolded row without USD markers', () => {
  const css = read('mobile-client.css'), terminal = read('terminal.js');
  assert.match(css, /\.account-summary \{[^}]*grid-template-columns:repeat\(6,minmax\(0,1fr\)\)[^}]*overflow:visible/);
  assert.match(css, /\.account-summary \{grid-template-columns:repeat\(3,minmax\(0,1fr\)\);grid-template-rows:repeat\(2,minmax\(0,1fr\)\);\}/);
  assert.match(terminal, /const fields=\[\['总权益',account\.totalEq\].*\['维持保证金',account\.mmr\]\]/);
  assert.match(terminal, /tile\.append\(make\('small',label\),make\('strong',numberText\(value,2\)\)\)/);
  assert.doesNotMatch(terminal, /make\('span',unit\)/);
});

test('hiding both market side panels expands the chart column while preserving fullscreen', () => {
  const css = read('mobile-client.css'), terminal = read('terminal.js'), html = read('index.html');
  assert.match(css, /\.workspace\.panels-collapsed \{grid-template-columns:minmax\(0,1fr\);\}/);
  assert.match(css, /\.workspace\.panels-collapsed \.main \{grid-column:1;\}/);
  assert.match(html, /class="workspace panels-collapsed ticket-hidden watchlist-hidden" id="marketView"/);
  for (const id of ['watchlist','ticket','quickPositions']) {
    assert.match(html, new RegExp(`id="${id}" hidden`));
  }
  assert.match(terminal, /\$\('marketView'\)\.classList\.toggle\('panels-collapsed',\$\('watchlist'\)\.hidden&&\$\('ticket'\)\.hidden\)/);
  assert.match(terminal, /classList\.toggle\('ticket-hidden',\$\('ticket'\)\.hidden\)/);
  assert.match(terminal, /classList\.toggle\('watchlist-hidden',\$\('watchlist'\)\.hidden\)/);
  assert.match(css, /\.workspace\.ticket-hidden:not\(\.panels-collapsed\).*grid-template-columns:minmax\(0,clamp\(144px,18vw,208px\)\) minmax\(0,1fr\)/);
  assert.doesNotMatch(terminal, /\$\('workspace'\)\.classList/);
  assert.match(terminal, /\$\('expandChart'\)\.onclick=\(\)=>\{const full=\$\('app'\)\.classList\.toggle\('full'\)/);
});

test('options and Deribit volatility pages use bounded public data routes and no order APIs', () => {
  const html=read('index.html'), pages=read('market-pages.js'), css=read('mobile-client.css'), main=fs.readFileSync(path.join(__dirname,'..','app','src','main','java','com','qqokx','rr','MainActivity.java'),'utf8');
  assert.match(html,/data-tab="options"/); assert.match(html,/data-tab="volatility"/);
  assert.match(html,/id="optionStrikeMin"/); assert.match(html,/id="optionNear"/); assert.match(html,/id="optionRows"/);
  assert.doesNotMatch(html,/data-vol-period="14400"/); assert.match(html,/data-vol-period="3600"[^>]*>1小时/); assert.match(html,/data-vol-period="1D"/); assert.match(html,/data-vol-zoom="in"/); assert.match(html,/data-vol-zoom="out"/); assert.match(html,/id="volatilityChart"/);
  assert.match(html,/class="wide-only" data-tab="options"/); assert.match(html,/class="wide-only" data-tab="volatility"/); assert.match(css,/@media\(max-width:680px\)\{\.navigation button\.wide-only\{display:none!important\}\}/);
  assert.match(pages,/<tr[^>]*>\$\{cells\(C,false\)\}.*\$\{cells\(P,true\)\}<\/tr>/);
  assert.match(pages,/return put \? holding\+quotes\+volatility\+delta\+theta : theta\+delta\+volatility\+quotes\+holding/);
  assert.match(pages,/rows\.slice\(-volVisibleCount\)/); assert.match(pages,/volVisibleCount.*0\.7/);
  assert.match(pages,/public\/instruments\?instType=OPTION/); assert.match(pages,/public\/opt-summary\?instFamily=/);assert.doesNotMatch(pages,/public\/opt-summary\?uly=/);
  assert.match(pages,/public\/mark-price\?instType=OPTION&instFamily=/);
  assert.match(pages,/get_volatility_index_data/); assert.match(pages,/volPeriod='3600'/);
  assert.doesNotMatch(pages,/setInterval\(/);
  assert.match(main,/www\.deribit\.com\/api\/v2\/public\/get_volatility_index_data/);
  assert.match(main,/"BTC"\.equals\(currency\)\|\|"ETH"\.equals\(currency\)/);
  assert.doesNotMatch(pages,/submitLimitOrder|previewLimitOrder|trade\/order/);
});

test('option quote cells show matching IV and separate the approximate bid and ask in USDT', () => {
  const html=read('index.html'), pages=read('market-pages.js'), css=read('mobile-client.css');
  assert.match(html,/<th class="option-strike" scope="col">行权价<\/th>/);
  assert.match(css,/\.option-table thead \.option-strike,\.option-table tbody \.option-strike\{text-align:center\}/);
  assert.match(pages,/optionPriceCell\(t\.bidPx,s\.bidVol,'option-bid','bid-btc'\)/);
  assert.match(pages,/optionPriceCell\(t\.askPx,s\.askVol,'option-ask','ask-btc'\)/);
  assert.match(pages,/optionPriceCell\(markPrices\.get\(option\.instId\),s\.markVol\?\?s\.iv,'option-mark','quote-extra'\)/);
  assert.match(css,/\.option-price span,\.option-price small\{display:block\}/);
  assert.match(css,/option-price\.option-bid span\{color:var\(--opt-bid\)/);
  assert.match(css,/option-price\.option-mark span\{color:var\(--opt-mark\)/);
  assert.match(css,/option-price\.option-ask span\{color:var\(--opt-ask\)/);
  const helpers=pages.slice(pages.indexOf('  function optionPriceCell'),pages.indexOf('  function optionThetaCell'));
  const {optionPriceCell,optionUsdtCell}=new Function('fmt','safe','spot',
    helpers+'; return {optionPriceCell,optionUsdtCell};')((v,n)=>Number(v).toFixed(n),String,60000);
  assert.match(optionPriceCell('0.001','0.62','option-bid'),/<small>62\.00%<\/small>/);
  assert.match(optionPriceCell('0.001','0','option-bid'),/<small>0\.00%<\/small>/);
  assert.match(optionPriceCell('','0.62','option-bid'),/<small>—<\/small>/);
  assert.match(optionUsdtCell('0.001','option-bid'),/<span>60\.00<\/span>/);
  assert.match(optionUsdtCell('0.02','option-ask',3000),/<span>60\.00<\/span>/);
  assert.match(optionUsdtCell('','option-ask'),/<span>—<\/span>/);
  const thetaDeclaration=pages.match(/function optionThetaCell\(value,underlyingPrice=spot\)\{[^\n]+\}/)?.[0];
  assert.ok(thetaDeclaration,'theta USDT conversion helper exists');
  const thetaHelper=new Function('fmt','safe','spot',`${thetaDeclaration}; return optionThetaCell;`)((v,n)=>Number(v).toFixed(n),String,60000);
  assert.match(thetaHelper(-0.0009),/≈ -54\.00 USDT/);
  assert.match(thetaHelper(0.0005),/≈ 30\.00 USDT/);
  assert.match(pages,/const theta=optionThetaCell\(s\.theta,spot\)/);
  assert.match(css,/\.option-theta span,\.option-theta small\{display:block\}/);
});

test('chart display settings show current position cost line when the position panel is opened', () => {
  const html = read('index.html'), terminal = read('terminal.js'), chart = read('rr-chart.js'), marketData = read('market-data.js');
  assert.match(html, /id="showOrdersOverlay" type="checkbox" checked/);
  assert.match(html, /id="showPositionOverlay" type="checkbox"/);
  assert.match(terminal, /const chartDisplay = \{orders:true,position:false,average:false,averageLine:false,reverse:false,ema:true,xzzb:false,xzzbMa:false,structure:false,structureLevels:false,visibleVp:false,fixedVp:false\}/);
  assert.match(terminal, /chartDisplay\.ema=chartDisplay\.ema!==false/);
  assert.match(terminal, /RRChart\.setDisplayOptions\(chartDisplay\)/);
  assert.match(terminal, /displayInputs=\{average:'showAverageCandles',averageLine:'showAverageKlineLine',reverse:'showReverseCandles',ema:'showEmaLines',ema15ma50:'showEma15Ma50',xzzb:'showXzzb',xzzbMa:'showXzzbMa',structure:'showStructure',structureLevels:'showStructureLevels'\}/);
  assert.match(html,/id="showAverageKlineLine" type="checkbox">平均K线线/);
  assert.match(chart,/data-average-kline-line/);
  assert.doesNotMatch(html,/id="rrOrderType"/);
  assert.match(terminal,/entryPx:plan\.entry\.toFixed/);
  assert.match(terminal,/const trigger=result\.ordType==='trigger'/);
  assert.match(html,/id="showAverageCandles" type="checkbox">平均K线/);
  assert.match(html,/id="showXzzbMa" type="checkbox">XZZB均线/);
  assert.match(html,/id="showStructureLevels" type="checkbox">结构前高\/前低/);
  assert.match(html, /id="showEmaLines" type="checkbox" checked>EMA 1–4/);
  assert.match(html, /id="showEma15Ma50" type="checkbox">EMA15 \+ MA50/);
  assert.match(chart, /data-extra-ma':period/);
  assert.match(chart, /emaValues\(15,allPlottedCandles\)/);
  assert.match(chart, /smaSeries\(allPlottedCandles,50\)/);
  assert.match(terminal, /activeStudies\.push\('EMA15 \/ MA50'\)/);
  assert.match(chart,/function heikinAshi\(rows\)/);
  assert.match(chart,/const haClose=\(open\+high\+low\+close\)\/4/);
  assert.match(chart,/previousOpen\+previousClose\)\/2/);
  assert.match(chart,/reverseAnchor \* reverseAnchor \/ Number\(value\)/);
  assert.match(chart,/displayOptions\.reverse && lineScale\.reverseAnchor/);
  assert.match(chart,/function xzzbValues\(rows\)/);
  assert.match(chart,/ema\(a1,2\),b=ema\(b1,250\)/);
  assert.match(chart,/\[4,8,16,'#facc15'\].*\[13,26,52,'#fb923c'\]/);
  assert.match(chart,/data-xzzb-ma':item\.period/);
  assert.match(chart,/if \(displayOptions\.xzzbMa\)/);
  assert.match(chart,/xzzbValues\(allPlottedCandles\)/);
  assert.match(html,/id="showVisibleVp" type="checkbox">可视区 VP/);
  assert.match(html,/id="showFixedVp" type="checkbox">固定区间 VP/);
  assert.match(html,/id="drawVpRange" type="button"/);
  assert.match(chart,/function volumeProfile\(rows, rowCount = 24\)/);
  assert.match(chart,/function drawVolumeProfile\(profile, plot, y, first, last, mode\)/);
  assert.match(chart,/rrVpRange:\$\{vpOptions\.rangeKey\}/);
  assert.match(chart,/setVolumeProfileOptions\(options = \{\}\)/);
  assert.match(chart,/chart\.addEventListener\('pointerdown',event=>\{/);
  assert.match(chart,/const allPlottedCandles = displayOptions\.average \? heikinAshi\(candles\) : candles/);
  assert.match(chart,/const plottedCandles = allPlottedCandles\.slice\(viewStart, viewStart \+ visibleCount\)/);
  assert.match(chart,/function partialSmaSeries\(rows,period\)/);
  assert.match(chart,/emaValues\(Number\(period\),allPlottedCandles\)/);
  assert.match(chart,/if \(displayOptions\.ema !== false\) emaPeriods\.forEach/);
  assert.match(chart,/data-crosshair-v/);
  assert.match(marketData,/volume: Number\.isFinite\(baseVolume\) && baseVolume > 0 \? baseVolume/);
  assert.match(chart,/const volumeHeight = Math\.min\(42, Math\.max\(24, chartArea\.h \* \.16\)\)/);
  assert.match(chart,/data-volume-ts/);
  assert.match(chart,/infoBg\.setAttribute\('fill-opacity', '\.08'\)/);
  assert.match(chart,/cursorDateFormatter\.format\(date\).*weekdayFormatter\.format\(date\)/);
  assert.match(chart,/`开 \$\{formatPrice\(candle\.open\)\}  高 \$\{formatPrice\(candle\.high\)\}`/);
  assert.match(chart,/`低 \$\{formatPrice\(candle\.low\)\}  收 \$\{formatPrice\(candle\.close\)\}/);
  assert.match(chart,/const activeEma = \[\]/);
  assert.match(chart,/emaValues\(Number\(period\), emaCandlesSource\)\[index\]/);
  assert.match(chart,/if \(value != null && Number\.isFinite\(value\)\) activeEma\.push\(`EMA\$\{period\}/);
  assert.match(chart,/if \(activeLine \|\| activeAvwapPointerId != null \|\| avwapOptions\.selecting\) return;\s*const localX/);
  assert.match(chart,/localX>bounds\.plot\.x\+bounds\.plot\.w\)\{[\s\S]*?crosshairPoint=null;[\s\S]*?return;\s*\}\s*crosshairPoint = \{ x: event\.clientX, y: event\.clientY \};\s*updateCrosshair\(\);/);
  assert.match(chart,/formatAxisTime = ts => .*weekdayFormatter\.format\(date\).*date\.getFullYear\(\)/);
  assert.match(chart,/swingStructure\(allPlottedCandles\)/);
  assert.match(chart,/Number\(candles\[0\]\?\.close\)/);
  assert.match(chart,/function swingStructure\(rows\)/);
  assert.match(chart,/data-structure-level':key/);
  assert.match(chart,/if \(displayOptions\.structureLevels && structure\)/);
  assert.match(chart,/i-4,i\+1/);
  assert.match(chart,/结构多/);
  assert.match(chart,/结构空/);
  assert.match(terminal, /chartDisplay\.orders\?chartOrders:\[\]/);
  assert.match(terminal, /showOrdersOverlay'\)\.onchange=\(\)=>\{chartDisplay\.orders=\$\('showOrdersOverlay'\)\.checked;localStorage\.setItem\('rrChartDisplay',JSON\.stringify\(chartDisplay\)\);if\(chartDisplay\.orders\)refreshChartOrders\(true\);else\{chartOrderRequest=null;chartOrders=\[\]/);
  assert.match(terminal,/if \(chartDisplay\.orders && chartOrders\.length\) refreshChartOrders\(\)/);
  assert.match(terminal, /textContent='请先配置 OKX 实盘账号'/);
  assert.match(terminal, /textContent='当前品种不支持委托叠加'/);
  assert.match(terminal, /textContent='读取当前委托…'/);
  assert.match(terminal, /当前品种暂无未成交委托/);
  assert.match(terminal, /send\.instId===symbol\)refreshChartOrders\(true\)/);
  assert.match(terminal, /chartDisplay\.position\?currentChartPositions\(\):\[\]/);
  assert.match(terminal, /if\(chartDisplay\.position\)refreshQuickPosition\(true\)/);
  assert.match(terminal, /if \(chartDisplay\.position && activeAccountRevision != null\) refreshQuickPosition\(\)/);
  assert.match(terminal, /if \(chartDisplay\.position\) refreshQuickPosition\(\)/);
  assert.match(terminal, /const rows=openPositions\(result\)\.filter\(row => row\.instId === instId\)/);
  assert.match(terminal, /function enablePositionOverlay\(\)\{chartDisplay\.position=true;\$\('showPositionOverlay'\)\.checked=true/);
  assert.match(terminal, /if\(id==='quickPositions'&&!\$\(id\)\.hidden\)\{enablePositionOverlay\(\);refreshQuickPosition\(\);\}/);
  assert.match(chart, /data-position-overlay/);
  assert.match(chart, /if \(positionOverlays\.length\) \{/);
  assert.doesNotMatch(chart, /if \(atLatest && positionOverlays\.length\)/);
  assert.match(chart, /持仓\$\{side\} 均价 \$\{formatPrice\(price\)\}/);
  assert.match(chart, /overlayLabel\.startsWith\('止损'\) \? '#e2555d'/);
  assert.match(chart, /overlayLabel\.startsWith\('止盈'\) \? '#37cf9d'/);
  assert.match(chart, /draw\(nextCandles, nextPlan, nextEmaPeriods, nextTick, onDrag, onViewportChange, orderRows, nextEmaSlots, nextPositions, nextCursorInstrument, onOrderDrag\)/);
});

test('position page loads close-fee estimates on entry with a 15-second details cache',()=>{
  const terminal=read('terminal.js');
  assert.match(terminal,/if\(!\$\('accountView'\)\.hidden&&positionSnapshot\.length\)maybeRefreshPositionDetails\(\)/);
  assert.match(terminal,/if \(next === 'account'\) \{[\s\S]*?else \{\s*refreshAccount\(\);\s*maybeRefreshPositionDetails\(\);/);
  assert.match(terminal,/Date\.now\(\)-lastPositionDetailsAt<15000/);
  assert.match(terminal,/native\('getPositionFees',\{families,accountRevision\}\)/);
  assert.match(terminal,/refreshPositionDetails'\)\.onclick = \(\) => maybeRefreshPositionDetails\(true\)/);
});

test('account history views stay on demand and use account-scoped read-only history bridges',()=>{
  const html=read('index.html'), history=read('history.js'), terminal=read('terminal.js'), native=fs.readFileSync(path.join(__dirname,'..','app','src','main','java','com','qqokx','rr','NativeOkxClient.java'),'utf8');
  assert.match(html,/data-account-view="orders"/);
  assert.match(html,/data-account-view="fills"/);
  assert.match(html,/data-account-view="positions-history"/);
  assert.match(html,/id="accountHistoryStatus"/);
  assert.match(terminal,/RRAccountHistory\?\.init\(native/);
  assert.match(terminal,/RRAccountHistory\?\.isHistory\(\)/);
  assert.match(history,/getHistoryOrders/);
  assert.match(history,/getHistoryFills/);
  assert.match(history,/getPositionHistory/);
  assert.match(history,/limit:LIMIT/);
  assert.match(history,/typeof result\.nextCursor==='string'/);
  assert.match(native,/case "getHistoryOrders": return historyOrders/);
  assert.match(native,/case "getHistoryFills": return historyFills/);
  assert.match(native,/case "getPositionHistory": return positionHistory/);
  assert.match(native,/requireCurrentHistoryRevision\(args\)/);
  assert.match(native,/orders-history-archive/);
  assert.match(native,/fills-history/);
  assert.match(native,/positions-history/);
  assert.match(history,/近7天常规委托。未成交即撤单约保留两小时/);
  assert.match(history,/近三个月常规委托。未成交即撤单可切换到「近7天」查询/);
});

test('OKX stock directory loads only when search opens and cannot block swap chart startup', () => {
  const market = read('market-data.js'), terminal = read('terminal.js');
  const catalog = market.slice(market.indexOf('async function catalog'), market.indexOf('async function equities()'));
  assert.match(catalog, /instType: 'SWAP'/);
  assert.doesNotMatch(catalog, /instType: 'FUTURES'/);
  assert.match(market, /async function equities\(\)[\s\S]*?instType: 'FUTURES'[\s\S]*?equityCatalogRows/);
  assert.match(terminal, /if\(searchOpen\)\{watchlistMode=false;\$\('search'\)\.focus\(\);loadEquityCatalog\(\);loadSpotCatalog\(\);\}/);
  assert.match(terminal, /equityCatalogLoading \? '正在加载 OKX 股票目录/);
  assert.match(terminal, /const extras=catalog\.filter\(row=>\['FUTURES','SPOT','OPTION'\]\.includes\(row\.instType\)\)/);
});

test('Android public market recovery follows VPN network and lifecycle changes without private reads', () => {
  const main = path.join(__dirname, '..', 'app', 'src', 'main');
  const activity = fs.readFileSync(path.join(main, 'java', 'com', 'qqokx', 'rr', 'MainActivity.java'), 'utf8');
  const terminal = read('terminal.js'), market = read('market-data.js');
  assert.match(fs.readFileSync(path.join(main, 'AndroidManifest.xml'), 'utf8'), /ACCESS_NETWORK_STATE/);
  assert.match(activity, /registerDefaultNetworkCallback/);
  assert.match(activity, /onLinkPropertiesChanged/);
  assert.match(activity, /networkRecoveryDispatch/);
  assert.match(activity, /proxyPublic\(target/);
  assert.match(market, /async function catalog\(signal\)/);
  assert.match(terminal, /window\.onAndroidNetworkChanged/);
  assert.match(terminal, /for\(let attempt=0;attempt<5;attempt\+\+\)/);
  assert.match(terminal, /schedulePublicRecovery\('手动刷新',true\)/);
  assert.match(terminal, /if \(!marketQuoteUsable \|\| !item\(\)\) recoverPublicMarket/);
  assert.match(terminal, /historyRequest\?\.abort\(\)/);
  assert.match(terminal, /latestRequest\?\.abort\(\)/);
});

test('chart position requests cache by instrument and never render a stale symbol response',()=>{
  const terminal=read('terminal.js');
  assert.match(terminal,/quickPositionCache\.set\(cacheKey,\{rows,at:Date\.now\(\)\}\)/);
  assert.match(terminal,/quickPositionCache\.get\(String\(activeAccountRevision\)\+'\/'\+symbol\)/);
  assert.match(terminal,/quickRequest\.instId!==instId\)quickRequest\.nextInstId=instId/);
  assert.match(terminal,/symbol===instId\s*&&\s*accountRevision===activeAccountRevision/);
  assert.match(terminal,/const next=request\.nextInstId\|\|symbol;.*next!==instId\)refreshQuickPosition\(\)/);
});

test('history positions convert realized PnL with one cached FX snapshot per settlement currency',()=>{
  const history=read('history.js'),market=read('market-data.js'),html=read('index.html'),css=read('mobile-client.css');
  assert.match(history,/\['realizedUsdt','已实现盈亏≈USDT'\]/);
  assert.match(history,/折算时点 \$\{snapshot\} · 已加载 \$\{rows\.length\} 条 · 可折算盈亏合计/);
  assert.match(history,/const list=await window\.RRMarket\.productSpecs/);
  assert.ok(history.indexOf('const list=await window.RRMarket.productSpecs')<history.indexOf('const ccys='));
  assert.match(history,/fxRates\.set\(ccy,rate\)/);
  assert.match(history,/if\(reset\).*fxRates=new Map\(\)/);
  assert.match(history,/view==='positions-history'&&previousView!==view/);
  assert.match(market,/async function currencyRate\(ccy, signal\)/);
  assert.match(market,/instId: `\$\{code\}-USDT`/);
  assert.match(html,/data-account-view="positions-history"/);
  assert.match(css,/\.history-total td\{font-weight:700/);
});

test('option chain shows mark, bid/ask sizes, Greeks, expiry, strike and cached private holdings with lightweight columns',()=>{
  const html=read('index.html'),pages=read('market-pages.js'),css=read('mobile-client.css');
  for(const label of ['标记价','买一量','卖一量','行权价','到期日','列设置'])assert.ok(html.includes(label));
  assert.match(html,/data-opt-col="bid-size"[^>]*> 买一量/);
  assert.match(html,/data-opt-col="ask-size"[^>]*> 卖一量/);
  assert.match(html,/data-opt-col="bid-btc" checked> 买一 BTC/);
  assert.match(html,/data-opt-col="ask-btc" checked> 卖一 BTC/);
  assert.match(html,/data-opt-col="bid-usdt"> 买一 USDT/);
  assert.match(html,/data-opt-col="ask-usdt"> 卖一 USDT/);
  assert.match(html,/data-opt-group="bid-btc">买一价/);
  assert.match(html,/data-opt-group="ask-btc">卖一价/);
  assert.match(html,/data-opt-group="bid-usdt">买一价/);
  assert.match(html,/data-opt-group="ask-usdt">卖一价/);
  assert.match(html,/data-opt-col="expiry"[^>]*> 到期日/);
  assert.match(html,/data-opt-col="expiry-summary" checked> 到期信息行/);
  assert.doesNotMatch(html,/data-opt-col="(?:bid-size|ask-size|expiry)" checked/);
  assert.match(pages,/window\.rrReadPositionSnapshot\?\.\(\)/);
  assert.match(pages,/markPx/);assert.match(pages,/bidSz/);assert.match(pages,/askSz/);
  assert.match(pages,/optionCache\.set\(requestedBase/);
  assert.match(pages,/const optionColumnDefaults=\{[^}]*'bid-btc':true,'ask-btc':true,'bid-usdt':false,'ask-usdt':false/);
  assert.match(pages,/optionUsdtCell\(t\.bidPx,'option-bid',spot,'bid-usdt'\)/);
  assert.match(pages,/optionUsdtCell\(t\.askPx,'option-ask',spot,'ask-usdt'\)/);
  assert.match(pages,/if\(revision!==optionLoadRevision\|\|optBase!==requestedBase\)return/);
  assert.match(pages,/class="option-expiry-row" data-expiry-group=/);
  assert.match(pages,/class="expiry-side call-side">看涨/);
  assert.match(css,/\.option-table \.expiry-left \.call-side,\.option-table \.expiry-right \.put-side\{text-align:center\}/);
  assert.match(pages,/const expiryLabel=exp=>exp\.length===6\?`20\$\{exp\.slice\(0,2\)\}-\$\{exp\.slice\(2,4\)\}-\$\{exp\.slice\(4,6\)\}`/);
  assert.match(pages,/const allExpiryRows=optRows\.filter\(x=>x\.expiry===exp\)/);
  assert.match(pages,/ATM IV/);
  assert.match(pages,/const countdown=expTime=>/);
  assert.match(pages,/optionColumnDefaults=\{[^}]*'bid-btc':true,'ask-btc':true,'bid-usdt':false,'ask-usdt':false/);
  assert.match(pages,/localStorage\.setItem\('rrOptionColumns',JSON\.stringify\(optionColumnSettings\)\)/);
  assert.match(pages,/row\.hidden=!optionColumnSettings\['expiry-summary'\]/);
  assert.match(pages,/row\.cells\[1\]\.colSpan=center/);
});

test('fee lookup scopes trade-fee queries to held families and only falls back for a unique family rate', () => {
  const market = read('market-data.js'), native = fs.readFileSync(path.join(__dirname, '..', 'app', 'src', 'main', 'java', 'com', 'qqokx', 'rr', 'NativeOkxClient.java'), 'utf8');
  assert.match(market, /familyFees\?\.unique === true/);
  assert.ok(market.includes('familyFees?.groups?.[groupId]'));
  assert.match(native, /trade-fee\?instType=\s*" \+ type \+ "&instFamily=/);
  assert.match(native, /groups\.length\(\) == 1/);
  assert.match(native, /!hasAmbiguousGroup && groups\.length\(\) == 1/);
});

test('orders hide canceled by default and expose canceled/all filters', () => {
  const html = read('index.html'), orders = read('order-management.js');
  assert.match(html, /id="orderStateFilter"><option value="active">/);
  assert.match(html, /option value="all"/);
  assert.match(html, /option value="canceled"/);
  assert.match(orders, /this\.filter\?\.value==='all'/);
  assert.match(orders, /'mmp_canceled','canceled_by_user'/);
});

test('custom watchlist supports OKX spot, weekly candles, and book chart docking controls',()=>{
  const html=read('index.html'),market=read('market-data.js'),terminal=read('terminal.js'),css=read('mobile-client.css');
  const native=fs.readFileSync(path.join(__dirname,'..','app','src','main','java','com','qqokx','rr','MainActivity.java'),'utf8');
  assert.match(html,/id="toggleWatchlist"/);
  assert.match(html,/id="showEma15Ma50"/);
  assert.match(html,/data-tf="1W"/);
  assert.match(market,/async function spotCatalog\(\)[\s\S]*?request\('\/api\/v5\/public\/instruments', \{ instType: 'SPOT' \}\)[\s\S]*?request\('\/api\/v5\/market\/tickers', \{ instType: 'SPOT' \}\)/);
  assert.match(market,/instType === 'SPOT' \? Promise\.resolve\(\[\]\) : request\('\/api\/v5\/public\/mark-price'/);
  assert.match(market,/window\.RRMarket = \{ catalog, spotCatalog,/);
  assert.match(terminal,/localStorage\.getItem\('rrWatchlist'/);
  assert.match(terminal,/localStorage\.setItem\('rrWatchlist'/);
  const defaultOrder=['BTC-USDT-SWAP','ETH-USDT-SWAP','SOL-USDT-SWAP','DOGE-USDT-SWAP','BNB-USDT-SWAP','OKB-USDT-SWAP','ETH-BTC','SOL-BTC'];
  let lastIndex=-1;
  for(const instId of defaultOrder){const index=terminal.indexOf(`instId:'${instId}'`);assert.ok(index>lastIndex,`${instId} stays in the requested default order`);lastIndex=index;}
  assert.match(terminal,/savedFavorites===null\?defaultFavorites:JSON\.parse\(savedFavorites\)/);
  assert.match(css,/\.pair-name strong \{min-width:0;max-width:100%[^}]*overflow-wrap:anywhere/);
  assert.match(css,/\.pair-product \{[^}]*white-space:nowrap/);
  assert.match(css,/\.pair \.change \{grid-column:1\/-1/);
  assert.match(terminal,/function pairDisplayName\(row\)/);
  assert.match(terminal,/function pairProductLabel\(row\)/);
  assert.match(terminal,/name\.append\(make\('strong',pairDisplayName\(row\)\),make\('em',pairProductLabel\(row\),'pair-product'\)\)/);
  assert.match(native,/setDomStorageEnabled\(true\)/);
  assert.match(native,/loadUrl\("https:\/\/appassets\.androidplatform\.net\/index\.html"\)/);
  assert.match(terminal,/loadEquityCatalog\(\);loadSpotCatalog\(\)/);
  assert.match(terminal,/favorites\.some\(row=>row\.instType==='FUTURES'\)\)loadEquityCatalog\(\)/);
  assert.match(terminal,/const timeframe = tf/);
  assert.match(html,/id="toggleBookChart"/);
  assert.match(html,/id="bookChartMaximize"/);
  assert.match(html,/id="bookOpenMainChart"/);
  assert.match(terminal,/syncBookInstrumentToChart\(\)/);
  assert.match(terminal,/function openBookInstrumentInMain\(\)/);
  assert.match(terminal,/next==='orderbook'&&bookChartShown\)dockChartInBook\(true\)/);
  assert.match(terminal,/publicMarketVisible\(\)[\s\S]*?else if \(!\$\('review'\)\.open && !marketLoading && item\(\)\) loadChart\(true\)/);
  assert.match(css,/#orderbookView\.book-chart-maximized \.book-chart-pane #bookChartSlot \.chart-wrap/);
});

test('option main chart shows its full instrument name and mark price prominently',()=>{
  const html=read('index.html'),terminal=read('terminal.js'),market=read('market-data.js');
  assert.match(html,/id="marketMetaLabel">标记价格/);
  assert.match(terminal,/\$\('symbol'\)\.textContent=option\?symbol/);
  assert.match(terminal,/\$\('product'\)\.textContent=option\?'期权 · 标记价'/);
  assert.match(terminal,/\$\('price'\)\.textContent=display\(option\?data\?\.mark:data\?\.last\)/);
  assert.match(terminal,/\$\('marketMetaLabel'\)\.textContent=option\?'最新价':'标记价格'/);
  assert.match(market,/request\('\/api\/v5\/public\/mark-price', \{ instType, instId \}/);
});

test('option chart cursor uses instrument tick size and shows mark OHLC with current USDT reference',()=>{
  const chart=read('rr-chart.js'),terminal=read('terminal.js'),market=read('market-data.js');
  assert.match(terminal,/RRMarket\.productSpecs\('OPTION',\[id\],controller\.signal\)/);
  assert.match(terminal,/\{type:'OPTION',family:data\?\.underlyingFamily,reference:data\?\.underlyingRef\}/);
  assert.match(terminal,/instType === 'OPTION' \? 0\.000001 : 0\.01/);
  assert.match(market,/\/api\/v5\/market\/index-tickers',[\s\S]*?underlyingRef: finitePositive\(underlyingRows\[0\]\?\.idxPx\)/);
  assert.match(chart,/标记价格K线 · \$\{candle\.closed === false \? '最新（未收盘）' : '已收盘'\}/);
  assert.match(chart,/游标 \$\{optionPrice\(price\)\}/);
  assert.match(chart,/当前参考价/);
  assert.match(chart,/Number\(value\) \* optionReference/);
  assert.match(chart,/activeEma\.push\(`EMA\$\{period\} \$\{formatPrice\(value\)\}`\)/);
});

test('AVWAP follows the desktop anchor interval, HLC3 and original volume across gaps', () => {
  const source = read('rr-chart.js').match(/function buildAvwap\(candles, anchorMs, step\) \{[\s\S]*?\n  \}/)[0];
  const calculate = vm.runInNewContext('(' + source + ')');
  const bars = [
    {ts:1000,high:12,low:7,close:11,volume:1,avwapVolume:2},
    {ts:2000,high:21,low:19,close:20,volume:1,avwapVolume:3},
    {ts:4000,high:22,low:20,close:21,volume:1,avwapVolume:0},
    {ts:5000,high:20,low:18,close:19,volume:1,avwapVolume:NaN},
    {ts:6000,high:23,low:21,close:22,volume:1,avwapVolume:1}
  ];
  const calculated = calculate(bars, 1999, 1000);
  assert.deepEqual(Array.from(bars, (_,i) => calculated.result[i]?.value), [10,16,16,undefined,17]);
  assert.equal(calculate(bars,2000,1000).result[1].value,20);
  assert.equal(calculate(bars,3000,1000).anchor,-1);
  assert.equal(calculate(bars.slice(2,4),null,1000).result.length,0);
  const recent = Array.from({length:103},(_,i)=>({...bars[0], ts:i*1000, low:i===0?1:i===7||i===15?3:6}));
  assert.equal(calculate(recent,null,1000).anchor,7);
});

test('option chart uses OKX mark-price candles for current and historical data',async()=>{
  const market=read('market-data.js'),terminal=read('terminal.js');
  assert.match(market,/const markPrice = instType === 'OPTION'/);
  assert.match(market,/const markLimit = Math\.min\(limit, 100\)/);
  assert.match(market,/markPrice \? '\/api\/v5\/market\/mark-price-candles' : '\/api\/v5\/market\/candles'/);
  assert.match(market,/markPrice \? '\/api\/v5\/market\/history-mark-price-candles' : '\/api\/v5\/market\/history-candles'/);
  assert.match(market,/function normalizeMarkCandles\(rows, volumeRows, beforeTs, includeForming = false\)/);
  const context = {window:{}, URLSearchParams, fetch:async url => ({
    ok:true, json:async () => ({code:'0', data:url.includes('mark-price-candles')
      ? [[3000,10,12,9,11,'1'], [2000,9,11,8,10,'1'], [1000,8,10,7,9,'1']]
      : [[3000,12,14,11,13,'0','0','0','1'], [1000,7,8,6,8,'25','0.25','0','1']]})
  })};
  vm.runInNewContext(market,context);
  const rows = await context.window.RRMarket.olderCandles('BTC-USD-261225-50000-C','1H',4000,undefined,'OPTION');
  assert.equal(rows[0].close,9);
  assert.equal(rows[0].volume,0.25);
  assert.equal(rows[0].avwapVolume,25);
  assert.equal(rows[1].volume,0);
  assert.ok(Number.isNaN(rows[1].avwapVolume));
  assert.equal(rows[2].avwapVolume,0);
  assert.match(terminal,/olderCandles\(instId, timeframe, oldest, controller\.signal, item\(\)\?\.instType\)/);
});

test('chart price precision preserves decimal ticks written in scientific notation',()=>{
  const chart=read('rr-chart.js');
  const declaration=chart.match(/function priceDigits\(value\) \{[\s\S]*?\n  \}/)?.[0];
  assert.ok(declaration,'priceDigits formatter must exist');
  const priceDigits=new Function(`${declaration}; return priceDigits;`)();
  assert.equal(priceDigits(1e-7),7);
  assert.equal(priceDigits(1e-10),10);
  assert.equal(priceDigits(0.0001),4);
  assert.equal(priceDigits(0.25),2);
  assert.match(chart,/const digits = priceDigits\(tickSize\)/);
});

test('theme button and RR same-side toggle clear only the plan draft', () => {
  const html = read('index.html'), theme = read('theme.js'), terminal = read('terminal.js');
  assert.match(html, /id="themeToggle"[^>]+aria-label/);
  assert.match(theme, /localStorage\.setItem\(key,value\)/);
  assert.match(terminal, /if\(plan\?\.side===side\)\{plan=null;preview=null/);
  assert.match(terminal, /function createPlan\(side\)/);
});

test('panel has no trading-parameter control; settings edit button remains guarded', () => {
  assert.doesNotMatch(read('index.html').match(/<div class="panel-bar"[\s\S]*?<\/div>/)?.[0] || '', /tradingParams/);
  assert.match(read('index.html'), /id="editParams">编辑参数/);
  assert.match(read('terminal.js'), /if\(editParamsButton\) editParamsButton\.onclick=editParams/);
});
