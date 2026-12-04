(() => {
  'use strict';
  const DEFAULTS = [
    ['contract','合约/分组'],['timeValue','时间价值'],['timeValueUsdt','时间 ≈USDT'],['intrinsicValue','内在价值'],['intrinsicValueUsdt','内在 ≈USDT'],
    ['bidPx','买一价'],['bidUsdt','买一 ≈USDT'],['askPx','卖一价'],['askUsdt','卖一 ≈USDT'],['markPx','标记价'],['avgPx','开仓价'],['avgUsdt','开仓 ≈USDT'],['openValueUsdt','开仓价值 ≈USDT'],['optionPremium','期权权利金'],['breakEvenPx','保本价格'],['positionSize','持仓量'],['optionSides','买购:卖购 | 买沽:卖沽'],['upl','浮盈亏'],['uplUsdt','浮盈 ≈USDT'],['realizedPnl','已实现盈亏'],['realizedUsdt','已实现 ≈USDT'],['closeFee','预估平仓手续费'],['marketValue','市值'],['delta','Delta(PA)持仓'],['theta','Theta(PA)持仓'],['thetaUsdt','持仓Theta ≈USDT']
  ];
  const EXTRA = [['gamma','Gamma(PA)持仓'],['vega','Vega(PA)持仓'],['deltaBs','Delta(BS)'],['gammaBs','Gamma(BS)'],['vegaBs','Vega(BS)'],['thetaBs','Theta(BS)'],['marketValueUsdt','市值 ≈USDT'],['uplRatio','浮盈比例']];
  const ALL = [...DEFAULTS,...EXTRA];
  const fmt = value => value == null || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('en-US',{maximumFractionDigits:8});
  const withUnit = (value, unit, key='') => value == null ? '—' : (unit === 'USDT' || (['marketValue','avgPx'].includes(key) && unit === 'USD') ? Number(value).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}) : (unit === 'BTC' && ['positionSize','marketValue'].includes(key) ? Number(value).toLocaleString('en-US',{maximumFractionDigits:4}) : fmt(value)))+(unit==='USD'?'':(unit?' '+unit:''));
  const positive = value => value != null && Number.isFinite(Number(value)) && Number(value) > 0;
  const safe = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  class PositionTable {
    constructor() {
      this.root = document.getElementById('positionTable');
      this.hidden = new Set(); this.folded = new Set();
      this.tradeRows = new WeakMap();
      let savedColumns = false;
      try { const saved=localStorage.getItem('rrPositionHiddenColumns'); if(saved!==null){this.hidden=new Set(JSON.parse(saved));savedColumns=true;} } catch {}
      if(!savedColumns) for (const [key] of EXTRA) this.hidden.add(key);
      this.root?.addEventListener('click', e => {
        const trade=this.tradeRows.get(e.target.closest('.position-contract-link'));
        if(trade){window.rrOpenPositionTrade?.(trade);return;}
        const button=e.target.closest('[data-fold-key]');
        if(button){
          const key=button.dataset.foldKey;
          this.folded.has(key)?this.folded.delete(key):this.folded.add(key);
          if(this.lastRows)this.render(this.lastRows);
        }
      });
      document.getElementById('positionColumns')?.addEventListener('click', e => {e.preventDefault();this.showChooser();});
      for (const id of ['positionSearch','positionType','positionDirection']) document.getElementById(id)?.addEventListener(id==='positionSearch'?'input':'change',()=>this.render(this.lastRows||[]));
      document.getElementById('togglePositionGroups')?.addEventListener('click',()=>{if(this.lastRows?.length){const keys=[...new Set(this.lastRows.flatMap(r=>[this.groupKey(r),this.expiryKey(r)].filter(Boolean)))];const allFolded=keys.every(k=>this.folded.has(k));this.folded=allFolded?new Set():new Set(keys);this.render(this.lastRows);}});
    }
    groupKey(row){const underlying=String(row.instId||'').split('-')[0]||'其他';return underlying;}
    expiryKey(row){return ['OPTION','FUTURES'].includes(row.instType)?this.groupKey(row)+'|'+(String(row.instId||'').split('-')[2]||'未分组'):'';}
    showChooser(){
      const button=document.getElementById('positionColumns'); if(!button)return;
      let panel=document.getElementById('positionColumnPicker');
      if(panel){panel.remove();return;}
      panel=document.createElement('div');panel.id='positionColumnPicker';panel.className='position-column-picker';panel.setAttribute('role','group');panel.setAttribute('aria-label','显示列');
      for(const [key,label] of ALL.filter(c=>c[0]!=='contract')){const labelEl=document.createElement('label'),input=document.createElement('input');input.type='checkbox';input.checked=!this.hidden.has(key);input.onchange=()=>{input.checked?this.hidden.delete(key):this.hidden.add(key);localStorage.setItem('rrPositionHiddenColumns',JSON.stringify([...this.hidden]));this.render(this.lastRows||[]);};labelEl.append(input,document.createTextNode(label));panel.append(labelEl);}
      button.insertAdjacentElement('afterend',panel);
    }
    render(rows){
      if(!this.root)return; this.lastRows=rows||[]; const scrollLeft=this.root.querySelector('.position-table-scroll')?.scrollLeft||0;
      const query=(document.getElementById('positionSearch')?.value||'').trim().toLocaleLowerCase();
      const type=document.getElementById('positionType')?.value||'', direction=document.getElementById('positionDirection')?.value||'';
      const filtered=this.lastRows.filter(row=>{
        if(type&&row.instType!==type)return false;
        const pos=Number(row.pos)||0, side=row.posSide==='long'?1:row.posSide==='short'?-1:Math.sign(pos);
        if(direction==='long'&&side<=0||direction==='short'&&side>=0)return false;
        const m=window.RRPositionMetrics?.build(row,this.details)||{};
        return !query||[row.instId,row.instType,row.instId?.split('-')[0],row.instId?.split('-')[2],row.posSide,m.direction,row.mgnMode,row.marginMode].some(v=>String(v||'').toLocaleLowerCase().includes(query));
      });
      this.root.replaceChildren();
      if(!filtered.length){this.root.classList.add('empty');this.root.textContent=this.lastRows.length?'没有匹配的持仓':'当前无持仓';return;}
      this.root.classList.remove('empty');
      const grouped=new Map();
      for(const row of filtered){const underlying=this.groupKey(row),parts=String(row.instId).split('-'),expiry=['OPTION','FUTURES'].includes(row.instType)?(parts[2]||'未分组'):'';const key=underlying; if(!grouped.has(key))grouped.set(key,{underlying,rows:[],expiries:new Map()});const group=grouped.get(key);group.rows.push(row);if(expiry){if(!group.expiries.has(expiry))group.expiries.set(expiry,[]);group.expiries.get(expiry).push(row);}}
      const columns=ALL.filter(([key])=>key==='contract'||!this.hidden.has(key));
      const wrap=document.createElement('div');wrap.className='position-table-scroll';
      const table=document.createElement('table');table.className='position-table';
      const thead=document.createElement('thead'),head=document.createElement('tr');
      for(const [key,label] of columns){const th=document.createElement('th');th.textContent=label;head.append(th);}thead.append(head);table.append(thead);
      const body=document.createElement('tbody');
      const metricsApi=window.RRPositionMetrics;
      const metricRows=new Map(filtered.map(row=>[row,metricsApi?.build(row,this.details)||{}]));
      const unitFor=(key,m)=>({timeValue:m.priceCcy,timeValueUsdt:'USDT',intrinsicValue:m.priceCcy,intrinsicValueUsdt:'USDT',bidPx:m.priceCcy,bidUsdt:'USDT',askPx:m.priceCcy,askUsdt:'USDT',markPx:m.priceCcy,avgPx:m.priceCcy,avgUsdt:'USDT',openValueUsdt:'USDT',optionPremium:m.priceCcy,breakEvenPx:m.breakEvenCcy||m.priceCcy,positionSize:m.positionSizeCcy,upl:m.pnlCcy,uplUsdt:'USDT',realizedPnl:m.pnlCcy,realizedUsdt:'USDT',closeFee:'USDT',marketValue:m.marketValueCcy,marketValueUsdt:'USDT',thetaUsdt:'USDT'})[key]||'';
      const textFor=(key,m)=>{if(key==='uplRatio')return m.uplRatio==null?'—':(m.uplRatio*100).toFixed(2)+'%';if(key==='positionSize'&&m.positionSizeCcy==='张')return withUnit(m.positionSize,'张');let text=withUnit(m[key],unitFor(key,m),key);if(key==='optionPremium'&&m[key]!=null)text=(m.direction==='short'?'收 ':'付 ')+text;if(key==='closeFee'&&m[key]==null)return m.closeFeeUnavailable||'未取得手续费率';if(key==='positionSize')text+=' ('+fmt(m.contracts)+' 张)';if(key==='marketValue'&&m.marketValueUsdt!=null&&m.marketValueCcy!=='USDT')return text+' (≈'+withUnit(m.marketValueUsdt,'USDT')+')';return key==='upl'&&m.uplRatio!=null?text+' ('+(Number(m.uplRatio)*100).toFixed(2)+'%)':text;};
      const toneFor=(key,value,row)=>{if(['timeValue','intrinsicValue'].includes(key))return 'tone-violet';if(['bidPx','askPx'].includes(key))return 'tone-amber';if(['markPx','avgPx','breakEvenPx'].includes(key))return 'tone-blue';if(['upl','uplUsdt','realizedPnl','realizedUsdt','theta','thetaUsdt'].includes(key))return Number(value)<0?'negative':Number(value)>0?'positive':'';if(['marketValue','marketValueUsdt'].includes(key)){const dir=String(row.posSide||'').toLowerCase();return dir==='short'||(dir!=='long'&&Number(row.pos)<0)?'negative':'positive';}if(['timeValueUsdt','intrinsicValueUsdt','bidUsdt','askUsdt','avgUsdt','openValueUsdt'].includes(key))return 'tone-teal';return '';};
      const drawRow=(row)=>{const metric=metricRows.get(row)||{};const tr=document.createElement('tr');for(const [key] of columns){const td=document.createElement('td');if(key==='contract'){let direction=metric.direction||row.posSide||((Number(row.pos)<0)?'空':'多');direction=({long:'多',short:'空',buy:'买',sell:'卖'})[String(direction).toLowerCase()]||direction;const mode=row.mgnMode||row.marginMode||'';td.className='position-contract';const supported=row.instType==='SWAP'&&/-USDT-SWAP$/.test(row.instId)||row.instType==='FUTURES'&&/^(BTC|ETH)-(USD|USDT)-[0-9]{6}$/.test(row.instId)||row.instType==='OPTION'&&/^(BTC|ETH)-USD-/.test(row.instId);
          if(supported){
            const link=document.createElement('button');
            link.type='button';
            link.className='position-contract-link';
            link.textContent=row.instId;
            link.setAttribute('aria-label','打开盘口 '+row.instId);
            this.tradeRows.set(link,row);
            td.append(link);
          } else td.textContent=row.instId;
          const detail=document.createElement('small');
          detail.textContent=row.instType+' · '+direction+(mode?' · '+(mode==='cross'?'全仓':mode==='isolated'?'逐仓':mode):'');
          td.append(detail);
        }
          else {const val=metric[key];td.textContent=key==='optionSides'?(metric.optionSides||'—'):textFor(key,metric);const tone=toneFor(key,val,row);if(tone)td.classList.add(tone);const unit=unitFor(key,metric);if(unit){td.title='币种：'+unit;if(unit==='USDT'&&val!=null)td.title+='；原始值：'+Number(val).toPrecision(12);}if(row.instType==='OPTION'&&key==='optionPremium')td.title='本轮累计开仓权利金，不含手续费；成交记录不足时显示 —';if(row.instType==='OPTION'&&key==='openValueUsdt')td.title='按开仓成交时的价格折算；成交记录不足时显示 —';}
          tr.append(td);}body.append(tr);};
      const subtotalRow=(label,rows,key)=>{const tr=document.createElement('tr');tr.className='position-subtotal-row';for(const [col] of columns){const td=document.createElement('td');if(col==='contract'){td.className='position-contract position-fold-cell';const button=document.createElement('button');button.type='button';button.dataset.foldKey=key;button.setAttribute('aria-expanded',String(!this.folded.has(key)));button.textContent=label+(this.folded.has(key)?' ▸':' ▾');td.append(button);}else if(col==='optionSides'){const buckets=new Map();for(const r of rows){const m=metricRows.get(r)||{};if(m.optionSides&&m.positionSize!=null){const k=m.optionSides+' '+(m.positionSizeCcy||'');buckets.set(k,(buckets.get(k)||0)+Math.abs(m.positionSize));}}td.textContent=[...buckets].map(([k,v])=>k+' '+fmt(v)).join(' · ')||'—';}else{const metrics=rows.map(r=>metricRows.get(r)||{});let val=null,unit='';if(['positionSize','upl','realizedPnl','marketValue'].includes(col)){unit=unitFor(col,metrics[0]||{});const same=unit&&metrics.every(m=>m[col]!=null&&unitFor(col,m)===unit);if(same){val=metrics.reduce((s,m)=>s+Number(m[col]),0);}else if(['upl','realizedPnl'].includes(col)){unit=metrics[0]?.[col+'Ccy']||'';if(unit&&metrics.every(m=>m[col]!=null&&m[col+'Ccy']===unit))val=metrics.reduce((s,m)=>s+Number(m[col]),0);}}
            else if(['uplUsdt','realizedUsdt','thetaUsdt','closeFee','marketValueUsdt'].includes(col)){const available=metrics.filter(m=>m[col]!=null);if(available.length){val=available.reduce((s,m)=>s+Number(m[col]),0);unit='USDT';}}
            else if(['delta','theta'].includes(col)){const available=metrics.filter(m=>m[col]!=null);if(available.length)val=available.reduce((s,m)=>s+Number(m[col]),0);}
            let approximate=false;if(col==='marketValue'&&val==null){const available=metrics.filter(m=>m.marketValueUsdt!=null);if(available.length){val=available.reduce((s,m)=>s+Number(m.marketValueUsdt),0);unit='USDT';approximate=true;}}const nativeMixed=['uplUsdt','realizedUsdt'].includes(col)&&new Set(metrics.map(m=>m.pnlCcy).filter(Boolean)).size>1;td.textContent=col==='uplRatio'?'—':(approximate||nativeMixed?'≈':'')+withUnit(val,unit,col,rows[0]?.instId);const tone=toneFor(col,val,{});if(tone)td.classList.add(tone);if(val!=null&&metrics.some(m=>m[col]==null)){td.textContent+=' 部分';td.title='部分持仓缺少该指标';}}tr.append(td);}body.append(tr);};
      for(const group of [...grouped.values()].sort((a,b)=>a.underlying.localeCompare(b.underlying))){
        const folded=this.folded.has(group.underlying);subtotalRow(group.underlying+' · '+group.rows.length+' 个持仓',group.rows,group.underlying);if(folded)continue;
        if(group.expiries.size){for(const [expiry,rows] of [...group.expiries].sort((a,b)=>a[0].localeCompare(b[0]))){const key=group.underlying+'|'+expiry;subtotalRow(expiry+' · '+rows.length+' 个持仓',rows,key);if(!this.folded.has(key))rows.forEach(drawRow);}group.rows.filter(r=>!['OPTION','FUTURES'].includes(r.instType)).forEach(drawRow);}else group.rows.forEach(drawRow);
      }
      table.append(body);wrap.append(table);this.root.append(wrap);wrap.scrollLeft=scrollLeft;
    }
    setDetails(details){this.details=details;this.render(this.lastRows||[]);}
  }
  window.RRPositionTable=new PositionTable();
})();
