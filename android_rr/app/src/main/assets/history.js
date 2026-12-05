(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const VIEWS = {
    orders: {title:'历史委托', method:'getHistoryOrders'},
    fills: {title:'历史成交', method:'getHistoryFills'},
    'positions-history': {title:'历史仓位', method:'getPositionHistory'}
  };
  const DERIVATIVES = new Set(['SWAP', 'FUTURES', 'OPTION']);
  const QUANTITIES = new Set(['sz', 'accFillSz', 'fillSz', 'closeTotalPos']);
  const specs = new Map();
  const LIMIT=30;
  let native=null, context=()=>({}), onCurrent=()=>{}, view='current', rows=[], cursor='', hasMore=false, loading=false, seq=0, lastKey='', fxRates=new Map(), fxSnapshotAt=0;
  const safe=(x)=>x==null||x===''?'—':String(x);
  const date=(x)=>{const n=Number(x);return Number.isFinite(n)&&n>0?new Date(n).toLocaleString():'—';};
  const side=(x)=>({buy:'买入',sell:'卖出',long:'多',short:'空',net:'净'}[String(x||'').toLowerCase()]||safe(x));
  const state=(x)=>({filled:'已成交',canceled:'已撤单',mmp_canceled:'做市保护撤单',live:'委托中',partially_filled:'部分成交',effective:'生效中'}[String(x||'').toLowerCase()]||safe(x));
  const ordType=(x)=>({limit:'限价',market:'市价',post_only:'只做Maker',ioc:'立即成交或取消',fok:'全部成交或取消'}[x]||safe(x));
  const eventType=(x)=>({'1':'部分平仓','2':'全平','3':'强平','4':'部分强平','5':'ADL 部分平仓','6':'ADL 全平'}[String(x)]||safe(x));
  const numericText=(x,digits=8)=>{if(x==null||x==='')return '—';const n=Number(x);return Number.isFinite(n)?n.toLocaleString('en-US',{maximumFractionDigits:digits}):safe(x);};
  function accountContext(){return context?.()||{};}
  function selectedType(){return $('historyProduct').value;}
  function key(){const c=accountContext();return [view,selectedType(),$('historyOrderRange').value,c.accountRevision,c.credentialsRevision].join('|');}
  function notice(){
    if(view==='orders')$('historyNotice').textContent=$('historyOrderRange').value==='3m'
      ?'近三个月常规委托。未成交即撤单可切换到「近7天」查询。'
      :'近7天常规委托。未成交即撤单约保留两小时。';
    else if(view==='fills')$('historyNotice').textContent='近三个月逐笔成交';
    else $('historyNotice').textContent='近三个月仓位变动，含部分平仓和全部平仓';
  }
  function columns(){
    if(view==='orders')return [['instId','品种'],['side','方向'],['ordType','类型'],['state','状态'],['px','委托价'],['avgPx','均价'],['sz','委托量'],['accFillSz','成交量'],['uTime','更新时间']];
    if(view==='fills')return [['instId','品种'],['side','方向'],['fillPx','成交价'],['fillSz','成交量'],['fee','手续费'],['fillTime','成交时间']];
    return [['instId','品种'],['posSide','多空'],['type','事件'],['openAvgPx','开仓均价'],['closeAvgPx','平仓均价'],['closeTotalPos','已平数量'],['realizedPnl','已实现盈亏'],['realizedUsdt','已实现盈亏≈USDT'],['uTime','更新时间']];
  }
  function pnlCurrency(row){return String(row.ccy||specs.get(row.instId)?.settleCcy||'').toUpperCase();}
  function convertedPnl(row){const pnl=Number(row.realizedPnl),ccy=pnlCurrency(row);if(!Number.isFinite(pnl)||!ccy)return null;if(ccy==='USDT')return pnl;const rate=fxRates.get(ccy);return Number.isFinite(rate)?pnl*rate:null;}
  function quantity(row,key){
    const value=row[key];
    if(value==null||value==='')return '—';
    const text=numericText(value);
    const type=row.instType||selectedType();
    const [base,quote]=String(row.instId||'').split('-');
    if(type==='SPOT'&&base){
      const unit=key==='sz'&&(row.tgtCcy==='quote_ccy'||(!row.tgtCcy&&row.ordType==='market'&&row.side==='buy'))
        ? quote : base;
      return unit?text+' '+unit:text;
    }
    if(!DERIVATIVES.has(type))return text;
    const spec=specs.get(row.instId);
    if(!spec || !base || !(Number(spec.ctVal)>0))return text+' 张';
    const multiplier=Number(spec.ctMult||1);
    if(!(multiplier>0))return text+' 张';
    let amount=Number(value)*Number(spec.ctVal)*multiplier;
    if(spec.ctType==='inverse'&&type!=='OPTION'){
      const reference=Number(row[{sz:'px',accFillSz:'avgPx',fillSz:'fillPx',closeTotalPos:'closeAvgPx'}[key]]);
      if(!(reference>0))return text+' 张';
      amount/=reference;
    }else if(spec.ctValCcy!==base)return text+' 张';
    if(!Number.isFinite(amount))return text+' 张';
    return numericText(amount,base==='BTC'?4:8)+' '+base+' ('+text+' 张)';
  }
  function cellValue(row,key){
    if(key==='side')return side(row[key]);
    if(key==='posSide')return side(row.direction||row.posSide);
    if(key==='state')return state(row[key]);
    if(key==='ordType')return ordType(row[key]);
    if(key==='type')return eventType(row[key]);
    if(key==='uTime'||key==='fillTime')return date(row[key]);
    if(QUANTITIES.has(key))return quantity(row,key);
    if(key==='fee'||key==='realizedPnl'){
      const ccy=key==='fee'?row.feeCcy:row.ccy;
      const val=numericText(row[key]);
      return ccy&&val!=='—'?`${val} ${ccy}`:val;
    }
    if(['px','avgPx','fillPx','openAvgPx','closeAvgPx'].includes(key))return numericText(row[key]);
    return safe(row[key]);
  }
  function render(){
    const root=$('historyRows');root.replaceChildren();
    const cols=columns(),table=document.createElement('table');table.className='account-history-table';
    const thead=document.createElement('thead'),hr=document.createElement('tr');
    for(const [,label] of cols){const th=document.createElement('th');th.scope='col';th.textContent=label;hr.append(th);}thead.append(hr);table.append(thead);
    const body=document.createElement('tbody');
    for(const row of rows){
      const tr=document.createElement('tr');
      for(const [key,label] of cols){
        const td=document.createElement('td');
        td.dataset.label=label;
        const converted=key==='realizedUsdt'?convertedPnl(row):null;
        td.textContent=key==='realizedUsdt'?(converted==null?'未折算':numericText(converted,2)+' USDT'):cellValue(row,key);
        if(key==='instId')td.className='history-instrument';
        if(key==='realizedPnl'&&Number(row[key])!==0&&Number.isFinite(Number(row[key])))td.className=Number(row[key])>0?'positive':'negative';
        if(key==='realizedUsdt'&&converted!=null)td.className=converted>0?'positive':converted<0?'negative':'';
        tr.append(td);
      }
      body.append(tr);
    }
    if(view==='positions-history'&&rows.length){const total=rows.reduce((sum,row)=>sum+(convertedPnl(row)??0),0),missing=rows.filter(row=>convertedPnl(row)==null).length;const tr=document.createElement('tr');tr.className='history-total';const td=document.createElement('td');td.colSpan=cols.length;const snapshot=fxSnapshotAt?new Date(fxSnapshotAt).toLocaleTimeString(): '—';td.textContent=`折算时点 ${snapshot} · 已加载 ${rows.length} 条 · 可折算盈亏合计 ${numericText(total,2)} USDT${missing?` · ${missing} 条未折算`:''}`;tr.append(td);body.prepend(tr);}
    table.append(body);root.append(table);root.classList.toggle('empty',rows.length===0);
    if(!rows.length&& !loading)root.textContent='暂无历史记录';
    $('historyMore').hidden=!hasMore;
    $('historyMore').disabled=loading;
  }
  function setView(next){
    const wasHistory=view!=='current';
    const previousView=view;
    view=VIEWS[next]?next:'current';
    document.querySelectorAll('[data-account-view]').forEach(b=>b.setAttribute('aria-selected',String(b.dataset.accountView===view)));
    const history=view!=='current';
    $('currentAccountContent').hidden=history;
    $('reloadAccount').hidden=history;
    $('accountStatus').hidden=history;
    $('accountHistoryView').hidden=!history;
    if(!history){seq++;loading=false;if(wasHistory)onCurrent();return;}
    $('historyTitle').textContent=VIEWS[view].title;
    $('historyOrderRangeWrap').hidden=view!=='orders';
    const allowSpot=view==='orders'||view==='fills';$('historyProduct').querySelector('option[value="SPOT"]').hidden=!allowSpot;
    if(!allowSpot&&selectedType()==='SPOT')$('historyProduct').value='SWAP';
    notice();
    if(lastKey!==key()||!rows.length||(view==='positions-history'&&previousView!==view))load(true);
  }
  async function load(reset){
    if(!VIEWS[view]||!native)return;
    if(!reset&&loading)return;
    const request=++seq;
    if(reset){rows=[];cursor='';hasMore=false;loading=false;if(view==='positions-history'){fxRates=new Map();fxSnapshotAt=Date.now();}}
    const ctx=accountContext(),requestKey=key();
    if(ctx.accountRevision==null||!ctx.accountName){
      $('historyRefresh').disabled=false;
      $('accountHistoryStatus').textContent='请先连接并选择 OKX 账号。';
      render();
      return;
    }
    loading=true;$('accountHistoryStatus').textContent=reset?'正在读取历史…':'正在加载更多…';
    $('historyRefresh').disabled=true;$('historyMore').disabled=true;
    if(reset)render();
    const args={accountRevision:ctx.accountRevision,instType:selectedType(),limit:LIMIT};
    if(cursor)args.after=cursor;
    if(view==='orders')args.range=$('historyOrderRange').value;
    try{
      const result=await native(VIEWS[view].method,args);
      const now=accountContext();
      if(request!==seq||requestKey!==key()||ctx.accountRevision!==now.accountRevision||ctx.credentialsRevision!==now.credentialsRevision)return;
      const items=Array.isArray(result.items)?result.items:[];
      if(!reset&&result.nextCursor===args.after){
        hasMore=false;
        $('accountHistoryStatus').textContent='分页没有推进，请刷新后重试。';
        loading=false;
        render();
        return;
      }
      rows=reset?items:[...rows,...items];
      if(view==='fills')rows.sort((a,b)=>Number(b.fillTime||b.ts||0)-Number(a.fillTime||a.ts||0));
      cursor=typeof result.nextCursor==='string'&&result.nextCursor!==args.after?result.nextCursor:'';
      hasMore=result.hasMore===true&&cursor!=='';
      lastKey=requestKey;
      $('accountHistoryStatus').textContent=rows.length?`已加载 ${rows.length} 条${hasMore?'':' · 已到最早记录'}`:'暂无历史记录';
      loading=false;
      render();
      const product=args.instType;
      const missing=[...new Set(items.map(row=>row.instId).filter(id=>id&&!specs.has(id)))];
      if(DERIVATIVES.has(product)&&missing.length&&window.RRMarket?.productSpecs){
        try {
          const list=await window.RRMarket.productSpecs(product,missing);
          if(request!==seq||requestKey!==key())return;
          for(const spec of list)specs.set(spec.instId,spec);
        } catch { /* Keep raw history visible; settlement currency stays unknown. */ }
      }
      if(view==='positions-history'){
        const ccys=[...new Set(rows.map(pnlCurrency).filter(ccy=>ccy&&ccy!=='USDT'&&!fxRates.has(ccy)))];
        await Promise.all(ccys.map(async ccy=>{try{const rate=await window.RRMarket.currencyRate(ccy);if(request===seq&&requestKey===key())fxRates.set(ccy,rate);}catch{if(request===seq&&requestKey===key())fxRates.set(ccy,NaN);}}));
        if(request===seq&&requestKey===key())render();
      }
    }catch(error){
      if(request===seq){loading=false;$('accountHistoryStatus').textContent='读取失败 · '+error.message;render();}
    }finally{
      if(request===seq){loading=false;$('historyRefresh').disabled=false;$('historyMore').disabled=false;}
    }
  }
  function reset(){seq++;rows=[];cursor='';hasMore=false;loading=false;lastKey='';fxRates=new Map();fxSnapshotAt=0;$('historyRefresh').disabled=false;$('accountHistoryStatus').textContent='账号已切换，请重新读取。';render();}
  function init(nativeFn,getContext,onCurrentFn){
    native=nativeFn;context=getContext;onCurrent=onCurrentFn||(()=>{});
    document.querySelectorAll('[data-account-view]').forEach(b=>b.addEventListener('click',()=>setView(b.dataset.accountView)));
    $('historyProduct').addEventListener('change',()=>{notice();lastKey='';load(true);});
    $('historyOrderRange').addEventListener('change',()=>{notice();lastKey='';load(true);});
    $('historyRefresh').addEventListener('click',()=>{lastKey='';load(true);});
    $('historyMore').addEventListener('click',()=>load(false));
  }
  window.RRAccountHistory={init,setView,reset,isHistory:()=>view!=='current',currentView:()=>view};
})();
