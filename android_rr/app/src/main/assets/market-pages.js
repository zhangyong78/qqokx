(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const safe = text => String(text ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const request = async path => { const r = await fetch(path,{cache:'no-store'}); if(!r.ok) throw new Error('HTTP '+r.status); const j=await r.json(); if(j.code!=='0') throw new Error(j.msg||'行情请求失败'); return j.data||[]; };
  let optBase='BTC-USD', optExpiry='', optRows=[], spot=0, volBase='BTC', volPeriod='3600', optionLoadRevision=0;
  const optionCache=new Map(); let volatilityRows=[],volVisibleCount=120, optionTimer=null, optionLoading=false;
  function optionInstFields(id){const m=String(id).match(/^[A-Z]+-USD-(\d{6})-(\d+)-([CP])$/);return m?{expiry:m[1],strike:+m[2],side:m[3]}:null;}
  function fmt(v,n=4){const x=Number(v);return Number.isFinite(x)?x.toLocaleString('en-US',{maximumFractionDigits:n}):'—';}
  function optionPriceCell(value, volatility, tone, group=''){
    const price=Number(value);
    const hasPrice=Number.isFinite(price)&&price>0;
    const iv=volatility==null||volatility===''?NaN:Number(volatility);
    const validIv=hasPrice&&Number.isFinite(iv)&&iv>=0;
    const groupAttr=group?' data-opt-group="'+group+'"':'';
    return `<td class="option-price ${tone}"${groupAttr}><span>${safe(hasPrice?fmt(price,6):'—')}</span><small>${safe(validIv?(iv*100).toFixed(2)+'%':'—')}</small></td>`;
  }
  function optionUsdtCell(value, tone, underlyingPrice=spot, group=''){
    const price=Number(value);
    const amount=price*underlyingPrice;
    const text=Number.isFinite(amount)&&price>0&&underlyingPrice>0
      ? amount.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}) : '—';
    const groupAttr=group?' data-opt-group="'+group+'"':'';
    return `<td class="option-usdt ${tone}"${groupAttr}><span>${safe(text)}</span></td>`;
  }
  function optionThetaCell(value,underlyingPrice=spot){const theta=value==null||value===''?NaN:Number(value),converted=Number.isFinite(theta)&&underlyingPrice>0?theta*underlyingPrice:NaN,usdt=Number.isFinite(converted)?converted.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}):'—';return `<td class="option-theta" data-opt-group="greek"><span>${safe(Number.isFinite(theta)?fmt(theta,6):'—')}</span><small>≈ ${safe(usdt)} USDT</small></td>`;}
  async function loadOptions(force=false, background=false){ const requestedBase=optBase,revision=++optionLoadRevision; if(!background){$('optionStatus').textContent='读取 '+requestedBase+' 期权链…'; $('optionRows').replaceChildren();}
    document.querySelectorAll('[data-option-unit]').forEach(label=>label.textContent=requestedBase.split('-')[0]);
    try {
    let cached=optionCache.get(requestedBase); if(force||!cached||Date.now()-cached.at>30000){const [instruments,summary,tickers,underlying,marks]=await Promise.all([
      background&&cached?Promise.resolve(cached.instruments):request('/api/v5/public/instruments?instType=OPTION&instFamily='+encodeURIComponent(requestedBase)),
      request('/api/v5/public/opt-summary?instFamily='+encodeURIComponent(requestedBase)),
      request('/api/v5/market/tickers?instType=OPTION&instFamily='+encodeURIComponent(requestedBase)),
      request('/api/v5/market/ticker?instId='+encodeURIComponent(requestedBase.replace('-USD','')+'-USDT')),
      request('/api/v5/public/mark-price?instType=OPTION&instFamily='+encodeURIComponent(requestedBase))
    ]);if(revision!==optionLoadRevision||optBase!==requestedBase)return;cached={instruments,summary,tickers,underlying,marks,at:Date.now()};optionCache.set(requestedBase,cached);} const {instruments,summary,tickers,underlying,marks}=cached;
    if(revision!==optionLoadRevision||optBase!==requestedBase)return;
    spot=Number(underlying[0]?.last)||0; const summaries=new Map(summary.map(x=>[x.instId,x])); const quotes=new Map(tickers.map(x=>[x.instId,x])); const markPrices=new Map(marks.map(x=>[x.instId,x.markPx]));
    optRows=instruments.map(i=>{const p=optionInstFields(i.instId);return p?{...p,instId:i.instId,expTime:i.expTime,summary:summaries.get(i.instId)||{},quote:quotes.get(i.instId)||{}}:null}).filter(Boolean);
    const dates=[...new Set(optRows.map(x=>x.expiry))].sort(); if(!optExpiry||!dates.includes(optExpiry))optExpiry='';
    $('optionExpiries').innerHTML='<button data-expiry="" class="'+(!optExpiry?'active':'')+'">全部</button>'+dates.map(d=>'<button data-expiry="'+d+'" class="'+(optExpiry===d?'active':'')+'">'+d.slice(0,2)+'-'+d.slice(2,4)+'-'+d.slice(4)+'</button>').join('');
    const min=Number($('optionStrikeMin').value),max=Number($('optionStrikeMax').value),near=$('optionNear').value;
    let rows=optRows.filter(x=>(!optExpiry||x.expiry===optExpiry)&&(!min||x.strike>=min)&&(!max||x.strike<=max));
    if(near!=='all'&&spot>0){const range=spot*Number(near)/100;rows=rows.filter(x=>Math.abs(x.strike-spot)<=range);}
    const byExpiry=new Map();for(const x of rows){const key=x.expiry+'/'+x.strike;const p=byExpiry.get(key)||{};p[x.side]=x;byExpiry.set(key,p);}
    const groups=new Map();for(const pair of byExpiry.values()){const exp=(pair.C||pair.P).expiry,list=groups.get(exp)||[];list.push(pair);groups.set(exp,list);}
    const holds=new Map((window.rrReadPositionSnapshot?.()||[]).map(x=>[x.instId,x]));
    const ivValue=x=>{const n=Number(x?.summary?.markVol??x?.summary?.iv);return Number.isFinite(n)&&n>0?n:null;};
    const expiryLabel=exp=>exp.length===6?`20${exp.slice(0,2)}-${exp.slice(2,4)}-${exp.slice(4,6)}`:exp;
    const countdown=expTime=>{const ms=Number(expTime)-Date.now();if(!Number.isFinite(ms)||ms<=0)return '已到期';const totalMinutes=Math.floor(ms/60000),days=Math.floor(totalMinutes/1440),hours=Math.floor(totalMinutes%1440/60),minutes=totalMinutes%60;return days?`${days}天 ${hours}小时${minutes}分`:hours?`${hours}小时${minutes}分`:`${minutes}分`};
    const groupHtml=[...groups].sort((a,b)=>{const ta=Number(a[1][0].C?.expTime||a[1][0].P?.expTime)||0,tb=Number(b[1][0].C?.expTime||b[1][0].P?.expTime)||0;return ta-tb;}).map(([exp,contracts])=>{
      const allExpiryRows=optRows.filter(x=>x.expiry===exp),nearestStrike=[...new Set(allExpiryRows.map(x=>x.strike))].sort((a,b)=>Math.abs(a-spot)-Math.abs(b-spot))[0],nearest={C:allExpiryRows.find(x=>x.strike===nearestStrike&&x.side==='C'),P:allExpiryRows.find(x=>x.strike===nearestStrike&&x.side==='P')};const atmValues=[ivValue(nearest.C),ivValue(nearest.P)].filter(v=>v!=null);const atm=atmValues.length?atmValues.reduce((s,v)=>s+v,0)/atmValues.length:null;const expTime=Number((allExpiryRows.find(x=>Number(x.expTime)>0)||{}).expTime);
      const header=`<tr class="option-expiry-row" data-expiry-group="${safe(exp)}"><td colspan="9" class="expiry-left"><div class="expiry-content"><span class="expiry-side call-side">看涨</span><span>标的 ${safe(fmt(spot,2))} USDT · ATM IV ${safe(atm==null?'—':fmt(atm*100,2)+'%')}</span></div></td><th colspan="2" class="expiry-center">${safe(expiryLabel(exp))}</th><td colspan="9" class="expiry-right"><div class="expiry-content"><span class="expiry-side">剩余 ${safe(countdown(expTime))}</span><span class="expiry-side put-side">看跌</span></div></td></tr>`;
      const body=contracts.sort((a,b)=>(a.C||a.P).strike-(b.C||b.P).strike).map(({C={},P={}})=>{
        const cells=(option,put)=>{
          const s=option.summary||{},t=option.quote||{},h=holds.get(option.instId)||{};
          const theta=optionThetaCell(s.theta,spot);
          const delta=`<td data-opt-group="greek">${safe(fmt(s.delta))}</td>`;
          const iv=ivValue(option);
          const volatility=`<td class="iv-cell" data-opt-group="greek">${safe(iv==null?'—':fmt(iv*100,2)+'%')}</td>`;
          const bidSize=`<td data-opt-group="bid-size">${safe(fmt(t.bidSz,2))}</td>`;
          const askSize=`<td data-opt-group="ask-size">${safe(fmt(t.askSz,2))}</td>`;
          const bidUsdt=optionUsdtCell(t.bidPx,'option-bid',spot,'bid-usdt');
          const askUsdt=optionUsdtCell(t.askPx,'option-ask',spot,'ask-usdt');
          const bid=optionPriceCell(t.bidPx,s.bidVol,'option-bid','bid-btc');
          const mark=optionPriceCell(markPrices.get(option.instId),s.markVol??s.iv,'option-mark','quote-extra');
          const ask=optionPriceCell(t.askPx,s.askVol,'option-ask','ask-btc');
          const quotes=put ? askSize+askUsdt+ask+mark+bid+bidUsdt+bidSize
            : bidSize+bidUsdt+bid+mark+ask+askUsdt+askSize;
          const holding=`<td data-opt-group="holding">${safe(Number(h.pos)?fmt(h.pos,4)+' 张':'—')}</td>`;
          return put ? holding+quotes+volatility+delta+theta : theta+delta+volatility+quotes+holding;
        };
        return `<tr data-call-inst="${safe(C.instId||'')}" data-put-inst="${safe(P.instId||'')}">${cells(C,false)}<th class="option-strike">${safe(fmt(C.strike??P.strike,0))}</th><td data-opt-group="expiry">${safe(expiryLabel(exp))}</td>${cells(P,true)}</tr>`;
      }).join('');
      return header+body;
    }).join('');
    $('optionRows').innerHTML=groupHtml;
    $('optionRows').onclick=e=>{const cell=e.target.closest('.option-price');if(!cell)return;const row=cell.closest('tr[data-call-inst]');if(!row)return;const put=cell.cellIndex>row.querySelector('.option-strike').cellIndex;const instId=put?row.dataset.putInst:row.dataset.callInst;const px=cell.querySelector('span')?.textContent;if(instId)window.rrOpenTrade?.(instId,'OPTION',String(px||'').replace(/,/g,''));};
    applyOptionColumns();
    $('optionStatus').textContent=optRows.length+' 个合约 · 标的 '+fmt(spot,2)+' USDT · '+new Date().toLocaleTimeString();
  } catch(e){if(revision===optionLoadRevision&&optBase===requestedBase)$('optionStatus').textContent='期权链读取失败：'+e.message;} }
  function chartVol(rows){const svg=$('volatilityChart'),visible=rows.slice(-volVisibleCount),w=svg.clientWidth||800,h=svg.clientHeight||360;svg.setAttribute('viewBox',`0 0 ${w} ${h}`);svg.replaceChildren();if(!visible.length)return;const low=Math.min(...visible.map(x=>+x[3])),high=Math.max(...visible.map(x=>+x[2])),pad=12,step=(w-2*pad)/visible.length,scale=v=>h-pad-(v-low)/(high-low||1)*(h-2*pad);visible.forEach((r,i)=>{const x=pad+(i+.5)*step,up=+r[4]>=+r[1],color=up?'#159b72':'#d94a55';const wick=document.createElementNS('http://www.w3.org/2000/svg','line');wick.setAttribute('x1',x);wick.setAttribute('x2',x);wick.setAttribute('y1',scale(+r[2]));wick.setAttribute('y2',scale(+r[3]));wick.setAttribute('stroke',color);svg.append(wick);const rect=document.createElementNS(svg.namespaceURI,'rect');rect.setAttribute('x',x-step*.32);rect.setAttribute('y',Math.min(scale(+r[1]),scale(+r[4])));rect.setAttribute('width',Math.max(1,step*.64));rect.setAttribute('height',Math.max(1,Math.abs(scale(+r[1])-scale(+r[4]))));rect.setAttribute('fill',color);svg.append(rect);});}
  async function loadVol(){ $('volatilityStatus').textContent='读取 '+volBase+' DVOL…';try{const end=Date.now(),start=end-45*86400000,r=await fetch('/deribit/api/v2/public/get_volatility_index_data?currency='+volBase+'&resolution='+volPeriod+'&start_timestamp='+start+'&end_timestamp='+end,{cache:'no-store'});if(!r.ok)throw new Error('HTTP '+r.status);const payload=await r.json();if(payload.error)throw new Error(payload.error.message||'Deribit请求失败');volatilityRows=payload.result?.data||[];chartVol(volatilityRows);$('volatilityStatus').textContent=volBase+' DVOL · '+volatilityRows.length+' 根 · 最新 '+fmt(volatilityRows.at(-1)?.[4],2)+' · '+new Date().toLocaleTimeString();}catch(e){$('volatilityStatus').textContent='波动率读取失败：'+e.message;}}
  document.querySelectorAll('[data-option-base]').forEach(b=>b.onclick=()=>{optBase=b.dataset.optionBase;optExpiry='';document.querySelectorAll('[data-option-base]').forEach(x=>x.classList.toggle('active',x===b));loadOptions();});
  const optionColumnDefaults={greek:true,'quote-extra':true,'bid-size':false,'ask-size':false,expiry:false,holding:true,'expiry-summary':true,'bid-btc':true,'ask-btc':true,'bid-usdt':false,'ask-usdt':false};
  let optionColumnSettings={...optionColumnDefaults};
  try{optionColumnSettings={...optionColumnDefaults,...JSON.parse(localStorage.getItem('rrOptionColumns')||'{}')};}catch{}
  document.querySelectorAll('[data-opt-col]').forEach(input=>{
    input.checked=optionColumnSettings[input.dataset.optCol]!==false;
    input.onchange=()=>{
      optionColumnSettings[input.dataset.optCol]=input.checked;
      localStorage.setItem('rrOptionColumns',JSON.stringify(optionColumnSettings));
      applyOptionColumns();
    };
  });
  function applyOptionColumns(){
    document.querySelectorAll('[data-opt-col]').forEach(input=>{
      document.querySelectorAll('[data-opt-group="'+input.dataset.optCol+'"]').forEach(el=>el.hidden=!input.checked);
    });
    document.querySelectorAll('.option-expiry-row').forEach(row=>row.hidden=!optionColumnSettings['expiry-summary']);
    const headers=[...document.querySelectorAll('.option-table thead th')];
    const strikeIndex=headers.findIndex(cell=>cell.classList.contains('option-strike'));
    const rightStart=strikeIndex+2;
    const left=headers.slice(0,strikeIndex).filter(cell=>!cell.hidden).length;
    const center=headers.slice(strikeIndex,rightStart).filter(cell=>!cell.hidden).length;
    const right=headers.slice(rightStart).filter(cell=>!cell.hidden).length;
    document.querySelectorAll('.option-expiry-row').forEach(row=>{
      row.cells[0].colSpan=left;
      row.cells[1].colSpan=center;
      row.cells[2].colSpan=right;
    });
  }
  $('optionsRefresh').onclick=()=>loadOptions(true);['optionStrikeMin','optionStrikeMax','optionNear'].forEach(id=>$(id).onchange=()=>loadOptions(false));$('optionClear').onclick=()=>{$('optionStrikeMin').value=$('optionStrikeMax').value='';$('optionNear').value='all';optExpiry='';loadOptions(false);};$('optionExpiries').onclick=e=>{const b=e.target.closest('[data-expiry]');if(b){optExpiry=b.dataset.expiry;loadOptions(false);}};
  function scheduleOptionRefresh(){
    clearTimeout(optionTimer);
    if(document.hidden||$('optionsView').hidden)return;
    optionTimer=setTimeout(async()=>{
      if(document.hidden||$('optionsView').hidden)return;
      if(!optionLoading){optionLoading=true;try{await loadOptions(true,true);}finally{optionLoading=false;}}
      scheduleOptionRefresh();
    },30000);
  }
  document.addEventListener('visibilitychange',scheduleOptionRefresh);
  document.querySelectorAll('[data-vol-base]').forEach(b=>b.onclick=()=>{volBase=b.dataset.volBase;document.querySelectorAll('[data-vol-base]').forEach(x=>x.classList.toggle('active',x===b));loadVol();});document.querySelectorAll('[data-vol-period]').forEach(b=>b.onclick=()=>{volPeriod=b.dataset.volPeriod;document.querySelectorAll('[data-vol-period]').forEach(x=>x.classList.toggle('active',x===b));loadVol();});$('volatilityRefresh').onclick=loadVol;
  document.querySelectorAll('[data-vol-zoom]').forEach(b=>b.onclick=()=>{volVisibleCount=Math.max(30,Math.min(720,Math.round(volVisibleCount*(b.dataset.volZoom==='in'?0.7:1.4))));chartVol(volatilityRows);});
  window.addEventListener('resize',()=>{if(!$('volatilityView').hidden)chartVol(volatilityRows);});document.querySelectorAll('[data-tab]').forEach(b=>b.addEventListener('click',()=>{if(b.dataset.tab==='options')loadOptions();if(b.dataset.tab==='volatility')loadVol();scheduleOptionRefresh();}));
})();
