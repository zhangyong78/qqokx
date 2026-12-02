'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const assets = path.join(__dirname, '..', 'app', 'src', 'main', 'assets');
const read = name => fs.readFileSync(path.join(assets, name), 'utf8');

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
  assert.match(terminal, /matchMedia\('\(max-width: 680px\)'\)/);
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
  assert.match(html, /class="workspace" id="marketView"/);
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
  assert.match(pages,/return '<tr>'\+cells\(c\)/); assert.match(pages,/\+cells\(q\)\+'<\/tr>'/);
  assert.match(pages,/rows\.slice\(-volVisibleCount\)/); assert.match(pages,/volVisibleCount.*0\.7/);
  assert.match(pages,/public\/instruments\?instType=OPTION/); assert.match(pages,/public\/opt-summary\?instFamily=/);assert.doesNotMatch(pages,/public\/opt-summary\?uly=/);
  assert.match(pages,/public\/mark-price\?instType=OPTION&instFamily=/);
  assert.match(pages,/get_volatility_index_data/); assert.match(pages,/volPeriod='3600'/);
  assert.doesNotMatch(pages,/setInterval\(/);
  assert.match(main,/www\.deribit\.com\/api\/v2\/public\/get_volatility_index_data/);
  assert.match(main,/"BTC"\.equals\(currency\)\|\|"ETH"\.equals\(currency\)/);
  assert.doesNotMatch(pages,/submitLimitOrder|previewLimitOrder|trade\/order/);
});

test('option bid, mark and ask quotes show approximate USDT using the current underlying price', () => {
  const pages=read('market-pages.js'), css=read('mobile-client.css');
  assert.match(pages,/optionPriceCell\(t\.bidPx,'',spot\)\}\$\{optionPriceCell\(markPrices\.get\(x\.instId\),'quote-extra',spot\)\}\$\{optionPriceCell\(t\.askPx,'',spot\)\}/);
  assert.match(css,/\.option-price span,\.option-price small\{display:block\}/);
  const declaration=pages.match(/function optionPriceCell\(value,group='',underlyingPrice=spot\)\{[^\n]+\}/)?.[0];
  assert.ok(declaration,'option quote conversion helper exists');
  const helper=new Function('fmt','safe','spot',`${declaration}; return optionPriceCell;`)((v,n)=>Number(v).toFixed(n),String,60000);
  assert.match(helper('0.001'),/60\.00 USDT/);
  const ethHelper=new Function('fmt','safe','spot',`${declaration}; return optionPriceCell;`)((v,n)=>Number(v).toFixed(n),String,3000);
  assert.match(ethHelper('0.02'),/60\.00 USDT/);
  assert.match(helper(''),/≈ — USDT/);
});

test('chart display settings toggle pending orders immediately and load current position only on demand', () => {
  const html = read('index.html'), terminal = read('terminal.js'), chart = read('rr-chart.js');
  assert.match(html, /id="showOrdersOverlay" type="checkbox" checked/);
  assert.match(html, /id="showPositionOverlay" type="checkbox"/);
  assert.match(terminal, /const chartDisplay = \{orders:true,position:false\}/);
  assert.match(terminal, /chartDisplay\.orders\?chartOrders:\[\]/);
  assert.match(terminal, /showOrdersOverlay'\)\.onchange=\(\)=>\{chartDisplay\.orders=\$\('showOrdersOverlay'\)\.checked;localStorage\.setItem\('rrChartDisplay',JSON\.stringify\(chartDisplay\)\);if\(chartDisplay\.orders\)refreshChartOrders\(true\);else\{chartOrderRequest=null;chartOrders=\[\]/);
  assert.match(terminal,/if \(chartDisplay\.orders && chartOrders\.length\) refreshChartOrders\(\)/);
  assert.match(terminal, /textContent='请先配置 OKX 实盘账号'/);
  assert.match(terminal, /textContent='当前品种不支持委托叠加'/);
  assert.match(terminal, /textContent='读取当前委托…'/);
  assert.match(terminal, /textContent = chartOrders\.length \? '委托 ' \+ chartOrders\.length \+ ' 笔' : '当前品种暂无未成交委托'/);
  assert.match(terminal, /send\.instId===symbol\)refreshChartOrders\(true\)/);
  assert.match(terminal, /chartDisplay\.position\?currentChartPositions\(\):\[\]/);
  assert.match(terminal, /if\(chartDisplay\.position&&!currentChartPositions\(\)\.length\)refreshQuickPosition\(\)/);
  assert.match(terminal, /if \(chartDisplay\.position && activeAccountRevision != null\) refreshQuickPosition\(\)/);
  assert.match(terminal, /if \(chartDisplay\.position\) refreshQuickPosition\(\)/);
  assert.match(terminal, /const rows=openPositions\(result\)\.filter\(row => row\.instId === instId\)/);
  assert.match(chart, /data-position-overlay/);
  assert.match(chart, /draw\(nextCandles, nextPlan, nextEmaPeriods, nextTick, onDrag, onViewportChange, orderRows, nextEmaSlots, nextPositions\)/);
});

test('OKX stock directory loads only when search opens and cannot block swap chart startup', () => {
  const market = read('market-data.js'), terminal = read('terminal.js');
  const catalog = market.slice(market.indexOf('async function catalog()'), market.indexOf('async function equities()'));
  assert.match(catalog, /instType: 'SWAP'/);
  assert.doesNotMatch(catalog, /instType: 'FUTURES'/);
  assert.match(market, /async function equities\(\)[\s\S]*?instType: 'FUTURES'[\s\S]*?equityCatalogRows/);
  assert.match(terminal, /if\(searchOpen\)\{\$\('search'\)\.focus\(\);loadEquityCatalog\(\);\}/);
  assert.match(terminal, /equityCatalogLoading \? '正在加载 OKX 股票目录/);
  assert.match(terminal, /const equities=catalog\.filter\(row=>row\.instType==='FUTURES'\)/);
});

test('chart position requests cache by instrument and never render a stale symbol response',()=>{
  const terminal=read('terminal.js');
  assert.match(terminal,/quickPositionCache\.set\(cacheKey,\{rows,at:Date\.now\(\)\}\)/);
  assert.match(terminal,/quickPositionCache\.get\(String\(activeAccountRevision\)\+'\/'\+symbol\)/);
  assert.match(terminal,/quickRequest\.instId!==instId\)quickRequest\.nextInstId=instId/);
  assert.match(terminal,/symbol===instId\s*&&\s*accountRevision===activeAccountRevision/);
  assert.match(terminal,/const next=request\.nextInstId\|\|symbol;.*next!==instId\)refreshQuickPosition\(\)/);
});

test('option chain shows mark, bid/ask sizes, Greeks, expiry, strike and cached private holdings with lightweight columns',()=>{
  const html=read('index.html'),pages=read('market-pages.js');
  for(const label of ['标记价','买一量','卖一量','行权价','到期日','列设置'])assert.ok(html.includes(label));
  assert.match(pages,/window\.rrReadPositionSnapshot\?\.\(\)/);
  assert.match(pages,/markPx/);assert.match(pages,/bidSz/);assert.match(pages,/askSz/);
  assert.match(pages,/optionCache\.set\(requestedBase/);
  assert.match(pages,/if\(revision!==optionLoadRevision\|\|optBase!==requestedBase\)return/);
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
