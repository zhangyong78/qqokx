(() => {
  'use strict';
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const fmt = value => value == null || value === '' || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('en-US',{maximumFractionDigits:12});
  const text = (row, ...keys) => { for (const key of keys) if (row?.[key] != null && row[key] !== '') return row[key]; return null; };
  class OrdersPanel {
    constructor() {
      this.root = document.getElementById('orders'); this.status = document.getElementById('ordersActionStatus');
      this.native = {}; this.context = () => ({}); this.changed = () => {}; this.rows = []; this.externalRows = new Map(); this.rowIndex = new Map(); this.follow = new Map(); this.busy = false;
      this.filter = document.getElementById('orderStateFilter'); this.filter?.addEventListener('change',()=>this.render(this.rows));
      this.followRequest = null; this.specs = new Map(); this.specRequest = null;
      const delegate=event=>{const button=event.target.closest('[data-order-action]');if(button)this.begin(button.dataset.orderAction,button.dataset.ordId,button.dataset.field,button);};
      this.root?.addEventListener('click',delegate);document.getElementById('bookOrders')?.addEventListener('click',delegate);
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
    render(rows=[],target=this.root){
      if(!target)return; if(target===this.root)this.rows=Array.isArray(rows)?rows:[]; else {rows=Array.isArray(rows)?rows:[];this.externalRows.set(target,rows);} const source=target===this.root?this.rows:rows; const revision=this.context()?.accountRevision;
      this.loadSpecs(source);
      if(revision!==this.accountRevision){this.accountRevision=revision;this.follow.clear();this.loadFollows();}
      target.replaceChildren();
      const canceled = row => ['canceled','mmp_canceled','canceled_by_user','cancelled'].includes(String(text(row,'state','status')||'').toLowerCase());
      const visibleRows=source.filter(row=>this.filter?.value==='all'||(this.filter?.value==='canceled'?canceled(row):!canceled(row)));
      if(!visibleRows.length){target.classList.add('empty');target.textContent=source.length?'没有符合筛选条件的委托':'当前没有未完成委托';return;} target.classList.remove('empty');
      for(const row of visibleRows){const id=String(text(row,'ordId','orderId','algoId','id')??'');if(id)this.rowIndex.set(id,row);}
      const list=document.createElement('div');list.className='rr-order-list';
      for(const row of visibleRows){
        const id=String(text(row,'ordId','orderId','algoId','id')??''); const state=String(text(row,'state','status','stateLabel')??'未知');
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
        if(row.isAlgo&&row.ordType==='trigger'&&row.state==='live'&&String(row.instId||'').endsWith('-USDT-SWAP')){
          actions.innerHTML='<button type="button" class="danger" data-order-action="cancel-trigger" data-ord-id="'+esc(id)+'">撤销计划委托</button>';
        }
        else if(row.isAlgo&&['conditional','oco'].includes(row.ordType)&&row.state==='live'&&String(row.instId||'').endsWith('-USDT-SWAP')){
          actions.innerHTML='<button type="button" data-order-action="protection-edit" data-field="slTriggerPx" data-ord-id="'+esc(id)+'">改止损</button><button type="button" data-order-action="protection-edit" data-field="tpTriggerPx" data-ord-id="'+esc(id)+'">改止盈</button><button type="button" data-order-action="protection-breakeven" data-ord-id="'+esc(id)+'">止损到保本（含双向费）</button><button type="button" data-order-action="protection-r1" data-ord-id="'+esc(id)+'">止损到 1R</button><button type="button" data-order-action="protection-r2" data-ord-id="'+esc(id)+'">止损到 2R</button><input aria-label="N 倍 R" type="number" min="0.1" max="20" step="0.1" value="3" data-r-multiple style="width:58px"><button type="button" data-order-action="protection-rn" data-ord-id="'+esc(id)+'">止损到 N R</button>';
        }
        else if(follow){actions.innerHTML='<button type="button" class="follow-stop" data-order-action="stop-follow" data-ord-id="'+esc(id)+'">停止跟随</button>';}
        else if(open&&eligible){actions.innerHTML='<button type="button" data-order-action="amend" data-ord-id="'+esc(id)+'">改单</button><button type="button" class="danger" data-order-action="cancel" data-ord-id="'+esc(id)+'">撤单</button><button type="button" class="follow-start" data-order-action="chase" data-ord-id="'+esc(id)+'">'+((side==='buy')?'挂买一':'挂卖一')+'</button>';}
        card.append(actions);list.append(card);
      }
      target.append(list);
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
    async loadSpecs(rows=this.rows){
      if(this.specRequest||!window.RRMarket?.productSpecs)return;
      const idsByType=new Map(); for(const row of rows){if(!row.instId||!['SWAP','FUTURES','OPTION'].includes(row.instType))continue;if(!idsByType.has(row.instType))idsByType.set(row.instType,[]);idsByType.get(row.instType).push(row.instId);}
      if(!idsByType.size||[...idsByType.values()].flat().every(id=>this.specs.has(id)))return; const request={};this.specRequest=request;
      try{const batches=await Promise.all([...idsByType].map(([type,ids])=>window.RRMarket.productSpecs(type,ids)));if(this.specRequest!==request)return;for(const batch of batches)for(const spec of batch)this.specs.set(spec.instId,spec);this.render(this.rows);for(const [target,externalRows] of this.externalRows)this.render(externalRows,target);}
      catch{}finally{if(this.specRequest===request)this.specRequest=null;}
    }
    async begin(action,ordId,field,button){
      if(this.busy)return; const revision=this.context()?.accountRevision; const row=this.rowIndex.get(String(ordId))||this.rows.find(r=>String(text(r,'ordId','orderId','id'))===String(ordId)); if(!row)return;
      if(row.isAlgo){if(action==='protection-edit')return this.editProtection(row,field,'manual',null,revision);if(action.startsWith('protection-')){const mode=action.slice('protection-'.length);const multiple=mode==='rn'?button?.parentElement?.querySelector('[data-r-multiple]')?.value:null;return this.previewProtection(row,'slTriggerPx',mode,multiple,revision);}}
      if(row.isAlgo&&action==='cancel-trigger')return this.cancelTrigger(row,revision);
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
    renderInto(root,rows){this.render(rows,root);}
    clearTarget(root){this.externalRows.delete(root);root?.replaceChildren();}
    beginChartProtection(row,price,revision,field='slTriggerPx'){if(this.busy||!row?.algoId||!['slTriggerPx','tpTriggerPx'].includes(field))return;return this.previewProtection(row,field,'manual',price,revision);}
    editProtection(row,field,mode,multiple,revision){
      const old=field==='slTriggerPx'?row.slTriggerPx:row.tpTriggerPx;
      const current=Number(old),tick=Number(this.specs.get(row.instId)?.tickSz)||0;
      const low=current>0&&tick>0?Math.max(tick,Math.ceil(current*.8/tick)*tick):0,high=current>0&&tick>0?Math.floor(current*1.2/tick)*tick:0;
      const slider=current>0&&high>low?'<label>拖动微调（约 ±20%）<input id="rr-protection-slider" type="range" min="'+low+'" max="'+high+'" step="'+(tick*Math.max(1,Math.ceil((high-low)/500/tick)))+'" value="'+current+'"></label>':'';
      this.show(field==='slTriggerPx'?'修改止损触发价':'修改止盈触发价','<p>'+esc(row.instId)+' · 原价 '+esc(fmt(old))+' ('+esc(field==='slTriggerPx'?row.slTriggerPxType||'last':row.tpTriggerPxType||'last')+')</p>'+slider+'<label>新触发价<input id="rr-protection-price" type="number" step="any" inputmode="decimal" value="'+esc(old)+'"></label><p class="rr-order-warning">拖动或输入只会预览。当前价校验通过并二次确认后才会改单。</p>',[{label:'返回',onClick:()=>this.dialog.close()},{label:'预览修改',className:'primary',onClick:()=>{const price=this.dialog.querySelector('#rr-protection-price').value;this.dialog.close();this.previewProtection(row,field,mode,price,revision);}}]);
      const sliderInput=this.dialog.querySelector('#rr-protection-slider'),priceInput=this.dialog.querySelector('#rr-protection-price');
      if(sliderInput)sliderInput.addEventListener('input',()=>{priceInput.value=sliderInput.value;});
      priceInput?.addEventListener('input',()=>{const value=Number(priceInput.value);if(sliderInput&&value>=Number(sliderInput.min)&&value<=Number(sliderInput.max))sliderInput.value=String(value);});
    }
    async previewProtection(row,field,mode,value,revision){
      if(typeof this.native!=='function'){this.setStatus('原生止盈止损修改接口不可用',true);return;}
      this.busy=true;this.setStatus('正在核对止盈止损和最新价格…');
      try{
        const args={instId:row.instId,algoId:row.algoId||String(row.ordId||'').split(':')[0],field,mode,accountRevision:revision};
        if(mode==='manual')args.price=value;else if(mode==='rn')args.multiple=value;
        const plan=await this.callNative('previewProtectionAction',args);if(!this.accountCurrent(revision))return;if(!plan||plan.ok===false)throw new Error(plan?.message||'预览失败');
        const feeText=plan.feeRate===''?'手动输入价格，不按手续费换算':'账户吃单费率 '+(Number(plan.feeRate)*100).toFixed(4)+'%，快捷止损价按开平双向手续费估算；未计滑点和资金费';
        const loosens=field==='slTriggerPx'&&Number(plan.oldPx)>0&&(plan.posSide==='long'?Number(plan.newPx)<Number(plan.oldPx):Number(plan.newPx)>Number(plan.oldPx));
        this.show('确认止盈止损修改预览','<p>'+esc(plan.instId)+' · '+esc(plan.posSide==='long'?'多头':'空头')+' · '+esc(field==='slTriggerPx'?'止损':'止盈')+'</p><p>原触发价 '+esc(fmt(plan.oldPx))+' → 新触发价 '+esc(fmt(plan.newPx))+'</p><p>最新'+esc(plan.triggerType)+'价 '+esc(fmt(plan.lastPx))+' · 持仓均价 '+esc(fmt(plan.entryPx))+'</p><p>'+esc(feeText)+'</p><p class="rr-order-warning">'+(loosens?'⚠ 新止损会放宽现有保护，最大亏损距离将增加。':'')+'只有点击“继续确认”后才会出现最终原生确认框；新触发价必须仍在当前价有效一侧。</p>',[
          {label:'取消',onClick:()=>this.dialog.close()},{label:'继续确认',className:'primary',onClick:async()=>{this.dialog.close();const result=await this.callNative('confirmProtectionAction',{actionId:plan.actionId,accountRevision:revision});if(!this.accountCurrent(revision))return;if(result?.ok===false)throw new Error(result.message||'确认失败');this.setStatus('请在系统确认框中再次核对后提交');}}
        ]);this.setStatus('请确认新触发价；尚未提交');
      }catch(error){if(this.accountCurrent(revision))this.setStatus(error?.message||'止盈止损预览失败',true);}finally{this.busy=false;}
    }
    show(title,body,buttons){this.ensureDialog();this.dialog.querySelector('.rr-order-dialog-body').innerHTML='<h3>'+esc(title)+'</h3>'+body;const actions=this.dialog.querySelector('.rr-order-dialog-actions');actions.replaceChildren();for(const spec of buttons){const b=document.createElement('button');b.type='button';b.textContent=spec.label;b.className=spec.className||'';b.onclick=spec.onClick;actions.append(b);}this.dialog.showModal();}
    async cancelTrigger(row,revision){
      this.busy=true;this.setStatus('正在核对活动计划委托…');
      try{const plan=await this.callNative('previewTriggerCancel',{instId:row.instId,algoId:row.algoId,accountRevision:revision});if(!this.accountCurrent(revision))return;
        this.show('撤销计划委托','<p>'+esc(row.instId)+' · '+esc(row.side==='buy'?'买入':'卖出')+'</p><p>触发价 '+esc(fmt(row.triggerPx))+' · 触发后委托价 '+esc(fmt(row.orderPx))+'</p><p>数量 '+esc(fmt(row.sz))+' 张</p>',[
          {label:'返回',onClick:()=>this.dialog.close()},{label:'进入系统确认',className:'primary',onClick:async()=>{this.dialog.close();const result=await this.callNative('submitTriggerCancel',{previewId:plan.previewId,accountRevision:revision});if(!this.accountCurrent(revision))return;if(result?.ok===false)throw new Error(result.message||'撤销失败');this.setStatus('请在系统确认框中再次核对');}}
        ]);
      }catch(error){if(this.accountCurrent(revision))this.setStatus(error?.message||'撤销预览失败',true);}finally{this.busy=false;}
    }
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
  reset(){this.rows=[];this.externalRows.clear();this.rowIndex.clear();this.follow.clear();this.followRequest=null;if(this.dialog?.open)this.dialog.close();this.root?.replaceChildren();this.setStatus('');this.accountRevision=this.context()?.accountRevision;}
  }
  window.RROrders=new OrdersPanel();
})();
