(() => {
  'use strict';
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const fmt = value => value == null || value === '' || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('en-US',{maximumFractionDigits:12});
  const text = (row, ...keys) => { for (const key of keys) if (row?.[key] != null && row[key] !== '') return row[key]; return null; };
  class OrdersPanel {
    constructor() {
      this.root = document.getElementById('orders'); this.status = document.getElementById('ordersActionStatus');
      this.native = {}; this.context = () => ({}); this.changed = () => {}; this.rows = []; this.follow = new Map(); this.busy = false;
      this.filter = document.getElementById('orderStateFilter'); this.filter?.addEventListener('change',()=>this.render(this.rows));
      this.followRequest = null; this.specs = new Map(); this.specRequest = null;
      this.root?.addEventListener('click', event => { const button=event.target.closest('[data-order-action]'); if(button) this.begin(button.dataset.orderAction,button.dataset.ordId); });
      this.ensureDialog();
      if(this.root&&!this.status){this.status=document.createElement('p');this.status.id='ordersActionStatus';this.status.className='status';this.status.setAttribute('role','status');this.root.before(this.status);}
    }
    init({native={},context=()=>({}),changed=()=>{}}={}) {
      this.native=native; this.context=context; this.changed=changed; this.accountRevision=this.context()?.accountRevision;
      this.loadFollows();
    }
    ensureDialog(){
      if(this.dialog || !document.body) return;
      this.dialog=document.createElement('dialog'); this.dialog.className='rr-order-dialog'; this.dialog.innerHTML='<form method="dialog"><button class="rr-order-x" aria-label="关闭">×</button></form><div class="rr-order-dialog-body"></div><div class="rr-order-dialog-actions"></div>';
      document.body.append(this.dialog); this.dialog.addEventListener('click',e=>{if(e.target===this.dialog)this.dialog.close();});
    }
    accountCurrent(revision){return this.context()?.accountRevision===revision;}
    setStatus(message,error=false){for(const status of [this.status,document.getElementById('bookActionStatus')]){if(status){status.textContent=message||'';status.classList.toggle('is-error',!!error);}}}
    callNative(method,args){return this.native(method,args);}
    refreshFollow(){return this.loadFollows();}
    async loadFollows(){
      if(typeof this.native!=='function') return;
      const revision=this.context()?.accountRevision;
      if (revision == null || !this.context()?.accountName) return;
      if (this.followRequest) {
        this.followRequest.refreshAgain = true;
        return;
      }
      const request = {refreshAgain:false};
      this.followRequest = request;
      try {
        const result = await this.callNative('getOrderFollow', {accountRevision:revision});
        if (!this.accountCurrent(revision) || this.followRequest !== request) return;
        this.follow.clear();
        if (result.active && result.follow) this.follow.set(String(result.follow.ordId), result.follow);
        const status = result.follow?.message || result.message;
        if (status && !result.active) this.setStatus(status);
        else if (result.active) this.setStatus('正在跟随盘口');
        this.render(this.rows);
      } catch (error) {
        if (this.accountCurrent(revision) && this.followRequest === request) this.setStatus('跟随状态读取失败 · ' + error.message, true);
      } finally {
        if (this.followRequest === request) {
          this.followRequest = null;
          if (request.refreshAgain) this.loadFollows();
        }
      }
    }
    render(rows=[]){
      if(!this.root)return; this.rows=Array.isArray(rows)?rows:[]; const revision=this.context()?.accountRevision;
      this.loadSpecs();
      if(revision!==this.accountRevision){this.accountRevision=revision;this.follow.clear();this.loadFollows();}
      this.root.replaceChildren();
      const canceled = row => ['canceled','mmp_canceled','canceled_by_user','cancelled'].includes(String(text(row,'state','status')||'').toLowerCase());
      const visibleRows=this.rows.filter(row=>this.filter?.value==='all'||(this.filter?.value==='canceled'?canceled(row):!canceled(row)));
      if(!visibleRows.length){this.root.classList.add('empty');this.root.textContent=this.rows.length?'没有符合筛选条件的委托':'今日暂无订单';return;} this.root.classList.remove('empty');
      const list=document.createElement('div');list.className='rr-order-list';
      for(const row of visibleRows){
        const id=String(text(row,'ordId','orderId','id')??''); const state=String(text(row,'state','status','stateLabel')??'未知');
        const side=String(text(row,'side','orderSide')??'');
        const label={live:'待成交',partially_filled:'部分成交',filled:'已成交',canceled:'已撤单',mmp_canceled:'已撤单'}[state]||state;
        const open=state==='live' && Number(row.accFillSz)===0;
        const follow=this.follow.get(id); const card=document.createElement('article');card.className='rr-order-card'+(follow?' is-following':'');
        card.innerHTML='<div class="rr-order-top"><div><strong>'+esc(text(row,'instId','symbol')||'—')+'</strong><small>'+esc(({buy:'买入',sell:'卖出'})[side]||side)+' · '+esc(text(row,'ordTypeLabel','ordType')==='limit'?'限价':(text(row,'ordTypeLabel','ordType')||'—'))+'</small></div><span class="rr-order-state">'+esc(label)+'</span></div>'+
          '<div class="rr-order-stats"><div>委托价<b>'+esc(fmt(text(row,'px','price')) )+'</b></div><div>委托量<b>'+esc(this.amount(row,text(row,'sz','size','qty')) )+'</b></div><div>已成交<b>'+esc(this.amount(row,text(row,'accFillSz','filledSize','fillSz')) )+'</b></div></div>'+
          (follow?'<div class="rr-order-following">跟随运行中 · '+esc((follow.side||follow.targetSide)==='buy'?'买一':'卖一')+(follow.currentPx!=null?' · 最近价格 '+esc(fmt(follow.currentPx)):'')+'</div>':'');
        if(row.isAlgo){const detail=document.createElement('div');detail.className='rr-order-stats';detail.textContent='算法委托 · '+({oco:'双向止盈止损',conditional:'止盈止损',trigger:'条件触发'}[row.ordType]||row.ordType)+' · '+[['止盈',row.tpTriggerPx,row.tpTriggerPxType],['止损',row.slTriggerPx,row.slTriggerPxType],['触发',row.triggerPx,row.triggerPxType]].filter(([,px])=>Number(px)>0).map(([label,px,type])=>label+' '+fmt(px)+' ('+(type||'last')+')').join(' · ');card.append(detail);}
        if(!row.isAlgo){const exits=Array.isArray(row.attachAlgoOrds)?row.attachAlgoOrds:[];const parts=exits.flatMap(x=>[['止盈',x.tpTriggerPx,x.tpTriggerPxType],['止损',x.slTriggerPx,x.slTriggerPxType]].filter(([,px])=>Number(px)>0).map(([label,px,type])=>label+' '+fmt(px)+' ('+(type||'last')+')'));if(parts.length){const detail=document.createElement('div');detail.className='rr-order-stats';detail.textContent='附带止盈止损 · '+parts.join(' · ')+' · 入场成交后生效';card.append(detail);}}
        const actions=document.createElement('div');actions.className='rr-order-actions';
        const eligible=String(text(row,'instId','symbol')||'').endsWith('-USDT-SWAP')&&!!id&&['buy','sell'].includes(side)&&row.ordType==='limit';
        if(row.isAlgo){}
        else if(follow){actions.innerHTML='<button type="button" class="follow-stop" data-order-action="stop-follow" data-ord-id="'+esc(id)+'">停止跟随</button>';}
        else if(open&&eligible){actions.innerHTML='<button type="button" data-order-action="amend" data-ord-id="'+esc(id)+'">改单</button><button type="button" class="danger" data-order-action="cancel" data-ord-id="'+esc(id)+'">撤单</button><button type="button" class="follow-start" data-order-action="chase" data-ord-id="'+esc(id)+'">'+((side==='buy')?'挂买一':'挂卖一')+'</button>';}
        card.append(actions);list.append(card);
      }
      this.root.append(list);
    }
    amount(row,value){
      const count=Number(value),spec=this.specs.get(row.instId); if(!Number.isFinite(count)||!spec)return fmt(value)+' 张';
      const ctVal=Number(spec.ctVal),ctMult=Number(spec.ctMult||1),ccy=spec.ctValCcy;
      if(!(ctVal>0)||!(ctMult>0)||!ccy)return fmt(value)+' 张';
      const raw=Math.abs(count)*ctVal*ctMult; let amount=raw,unit=ccy;
      if(spec.ctType==='inverse'&&row.instType!=='OPTION'){
        const px=Number(row.markPx)>0?Number(row.markPx):Number(row.px)>0?Number(row.px):Number(row.avgPx);
        if(!(px>0))return fmt(value)+' 张'; amount=raw/px;unit=String(row.instId).split('-')[0];
      }
      return fmt(amount)+' '+unit+' ('+fmt(value)+' 张)';
    }
    async loadSpecs(){
      if(this.specRequest||!window.RRMarket?.productSpecs)return;
      const idsByType=new Map(); for(const row of this.rows){if(!row.instId||!['SWAP','FUTURES','OPTION'].includes(row.instType))continue;if(!idsByType.has(row.instType))idsByType.set(row.instType,[]);idsByType.get(row.instType).push(row.instId);}
      if(!idsByType.size||[...idsByType.values()].flat().every(id=>this.specs.has(id)))return; const request={};this.specRequest=request;
      try{const batches=await Promise.all([...idsByType].map(([type,ids])=>window.RRMarket.productSpecs(type,ids)));if(this.specRequest!==request)return;for(const batch of batches)for(const spec of batch)this.specs.set(spec.instId,spec);this.render(this.rows);}
      catch{}finally{if(this.specRequest===request)this.specRequest=null;}
    }
    async begin(action,ordId){
      if(this.busy)return; const revision=this.context()?.accountRevision; const row=this.rows.find(r=>String(text(r,'ordId','orderId','id'))===String(ordId)); if(!row)return;
      if(action==='stop-follow')return this.stopFollow(row,revision);
      if(action==='amend')return this.amend(row,revision);
      if(action==='chase')return this.startFollow(row,revision);
      if(action==='cancel')return this.preview({action,ordId,instId:text(row,'instId','symbol'),accountRevision:revision},row,revision);
    }
    beginBookAction(action,row){
      const revision=this.context()?.accountRevision;
      if(this.busy||this.dialog?.open||revision==null)return;
      if(action==='amend')return this.amend(row,revision);
      if(action==='cancel')return this.preview({action,ordId:row.ordId,instId:row.instId,instType:row.instType,accountRevision:revision},row,revision);
    }
    show(title,body,buttons){this.ensureDialog();this.dialog.querySelector('.rr-order-dialog-body').innerHTML='<h3>'+esc(title)+'</h3>'+body;const actions=this.dialog.querySelector('.rr-order-dialog-actions');actions.replaceChildren();for(const spec of buttons){const b=document.createElement('button');b.type='button';b.textContent=spec.label;b.className=spec.className||'';b.onclick=spec.onClick;actions.append(b);}this.dialog.showModal();}
    async amend(row,revision){
      const px=text(row,'px','price'); const id=text(row,'ordId','orderId','id');
      this.show('改单（改价格）','<p>'+esc(text(row,'instId','symbol'))+' · 当前委托价 '+esc(fmt(px))+'</p><label>新委托价<input id="rr-amend-price" type="number" step="any" inputmode="decimal" value="'+esc(px)+'"></label>',[
        {label:'取消',onClick:()=>this.dialog.close()},{label:'预览改单',className:'primary',onClick:async()=>{const price=this.dialog.querySelector('#rr-amend-price').value;if(!(Number(price)>0))return;this.dialog.close();await this.preview({action:'amend',ordId:id,instId:text(row,'instId','symbol'),instType:row.instType||'SWAP',price,accountRevision:revision},row,revision);}}
      ]);
    }
    async preview(payload,row,revision){
      if(typeof this.native!=='function'){this.setStatus('原生订单预览接口不可用',true);return;}
      this.busy=true;this.setStatus('正在获取操作预览…');
      try{
        const plan=await this.callNative('previewOrderAction',payload);if(!this.accountCurrent(revision))return;
        if(!plan||plan.ok===false)throw new Error(plan?.message||'预览失败');
        const actionLabel={amend:'改单',cancel:'撤单',chase:row.side==='buy'?'挂买一':'挂卖一'}[payload.action];
        const unit=row.instType==='SPOT'?String(row.instId).split('-')[0]:'张';
        const detailRows=[text(row,'instId','symbol')+' · '+actionLabel, '账号 '+(plan.accountName||this.context()?.accountName||''), '当前价格 '+fmt(plan.oldPx??row.px)+' · '+fmt(plan.oldSz??row.sz)+' '+unit];
        if(plan.accFillSz!=null) detailRows.push('已成交 '+fmt(plan.accFillSz)+' '+unit);
        if(plan.newPx!=null) detailRows.push('新价格 '+fmt(plan.newPx)+' · '+fmt(plan.newSz??row.sz)+' '+unit);
        if(plan.stopPx!=null) detailRows.push('止损 '+fmt(plan.stopPx)+' · 止盈 '+fmt(plan.targetPx));
        if(payload.action==='chase') detailRows.push('应用在前台时跟随盘口。有成交或切到后台即停止。');
        this.show('确认订单操作',detailRows.map(value=>'<p>'+esc(value)+'</p>').join(''),[
          {label:'返回',onClick:()=>this.dialog.close()},{label:'确认执行',className:'primary',onClick:async()=>{this.dialog.close();await this.confirm(plan,payload,revision);}}
        ]);this.setStatus('请核对预览内容后确认');
      }catch(error){if(this.accountCurrent(revision))this.setStatus(error?.message||'预览失败',true);}finally{this.busy=false;}
    }
    async confirm(plan,payload,revision){
      if(!this.accountCurrent(revision)){this.setStatus('账户已切换，请重新选择订单操作',true);return;}
      if(typeof this.native!=='function'){this.setStatus('原生订单确认接口不可用',true);return;}
      this.busy=true;this.setStatus('正在请求原生确认…');try{const result=await this.callNative('confirmOrderAction',{actionId:plan.actionId,accountRevision:revision});if(!this.accountCurrent(revision))return;if(result?.ok===false)throw new Error(result.message||'操作失败');this.setStatus(result?.awaitingNativeConfirmation?'请在原生窗口确认':(result?.message||'操作已提交'));this.changed();await this.loadFollows();}catch(error){if(this.accountCurrent(revision))this.setStatus(error?.message||'操作失败',true);}finally{this.busy=false;}
    }
    async startFollow(row,revision){
      const side=String(text(row,'side','orderSide')||'');const target=side==='buy'?'buy':'sell';const id=text(row,'ordId','orderId','id');
      await this.preview({action:'chase',ordId:id,instId:text(row,'instId','symbol'),targetSide:target,accountRevision:revision},row,revision);
    }
    async stopFollow(row,revision){
      const id=String(text(row,'ordId','orderId','id'));if(!this.accountCurrent(revision))return;
      const stop=async()=>{if(typeof this.native!=='function'){this.setStatus('原生停止跟随接口不可用',true);return;}this.busy=true;try{const result=await this.callNative('stopOrderFollow',{ordId:id,instId:text(row,'instId','symbol'),accountRevision:revision});if(!this.accountCurrent(revision))return;if(result?.ok===false)throw new Error(result.message||'停止失败');this.follow.delete(id);this.setStatus('已停止跟随，订单保留在最后委托价');this.render(this.rows);this.changed();}catch(error){if(this.accountCurrent(revision))this.setStatus(error?.message||'停止跟随失败',true);}finally{this.busy=false;}};
      this.show('停止跟随','<p>停止后订单将保留在最后委托价，不会自动撤单。</p>',[{label:'继续跟随',onClick:()=>this.dialog.close()},{label:'停止跟随',className:'danger',onClick:()=>{this.dialog.close();stop();}}]);
    }
  reset(){this.rows=[];this.follow.clear();this.followRequest=null;if(this.dialog?.open)this.dialog.close();this.root?.replaceChildren();this.setStatus('');this.accountRevision=this.context()?.accountRevision;}
  }
  window.RROrders=new OrdersPanel();
})();
