'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const context = {window:{}};
vm.runInNewContext(fs.readFileSync(path.join(__dirname,'../app/src/main/assets/position-metrics.js'),'utf8'),context);
const build = context.window.RRPositionMetrics.build;

test('accepts an opening fill one millisecond before position creation', () => {
  const instId='BTC-USD-261206-40000-P';
  const row={instId,instType:'OPTION',pos:'200',posSide:'net',cTime:'1001',uTime:'1001',ccy:'BTC'};
  const instrument={ctVal:'1',ctMult:'0.01',ctValCcy:'BTC',settleCcy:'BTC'};
  const fill={instId,posSide:'net',side:'buy',fillTime:'1000',fillSz:'200',fillPx:'0.0026',fillPxUsd:'135.56296'};
  const details={instruments:new Map([[instId,instrument]]),optionFills:new Map([[instId,[fill]]])};
  const result=build(row,details);
  assert.ok(Math.abs(result.optionPremium-0.0052)<1e-12);
  assert.ok(Math.abs(result.openValueUsdt-271.12592)<1e-9);
  details.optionFills.set(instId,[{...fill,fillTime:'999'}]);
  assert.equal(build(row,details).optionPremium,null);
  details.optionFills.set(instId,[{...fill,fillSz:'199'}]);
  assert.equal(build(row,details).optionPremium,null);
});

test('option opening value survives partial close for buyer and seller', () => {
  for (const [side,position,price,usd,expected,expectedUsd] of [
    ['buy',25,'0.0105','588.19635',0.00525,294.098175],
    ['sell',-25,'0.0044','246.17384',0.0022,123.08692],
  ]) {
    const instId='BTC-USD-261204-55000-P';
    const instrument={ctVal:'1',ctMult:'0.01',ctValCcy:'BTC',settleCcy:'BTC'};
    const row={instId,instType:'OPTION',pos:String(position),posSide:'net',cTime:'1000',uTime:'2000',avgPx:price,ccy:'BTC'};
    const opening={instId,posSide:'net',side,fillTime:'1000',fillSz:'50',fillPx:price,fillPxUsd:usd,billId:'1'};
    const close={instId,posSide:'net',side:side==='buy'?'sell':'buy',fillTime:'2000',fillSz:'25',fillPx:'0.03',billId:'2'};
    const details={instruments:new Map([[instId,instrument]]),optionFills:new Map([[instId,[close,opening]]])};
    const result=build(row,details);
    assert.ok(Math.abs(result.optionPremium-expected)<1e-12);
    assert.ok(Math.abs(result.openValueUsdt-expectedUsd)<1e-10);
    const before=build({...row,pos:String(position*2),uTime:'1000'},details);
    assert.equal(before.optionPremium,result.optionPremium);
    assert.equal(before.openValueUsdt,result.openValueUsdt);
    details.optionFills.set(instId,[opening]);
    assert.equal(build(row,details).optionPremium,null);
    details.optionFills.set(instId,[{...opening,fillPxUsd:'',fillIdxPx:''},close]);
    assert.equal(build(row,details).openValueUsdt,null);
    assert.ok(Math.abs(build(row,details).optionPremium-expected)<1e-12);
  }
});

test('opening value includes additions and handles a new position after reversal', () => {
  const instId='BTC-USD-261204-55000-P';
  const instrument={ctVal:'1',ctMult:'0.01',ctValCcy:'BTC',settleCcy:'BTC'};
  const row={instId,instType:'OPTION',pos:'15',posSide:'net',cTime:'1000',uTime:'4000',ccy:'BTC'};
  const fill=(side,size,price,time,id)=>({instId,posSide:'net',side,fillSz:String(size),fillPx:String(price),fillIdxPx:'50000',fillTime:String(time),billId:String(id)});
  const details={instruments:new Map([[instId,instrument]]),optionFills:new Map([[instId,[
    fill('sell',10,.02,1000,1),fill('buy',15,.03,2000,2),fill('buy',10,.04,3000,3),fill('sell',0.0,.04,4000,4),
  ]]])};
  assert.equal(build(row,details).optionPremium,null);
  details.optionFills.set(instId,details.optionFills.get(instId).slice(0,3));
  const result=build(row,details);
  assert.ok(Math.abs(result.optionPremium-0.0055)<1e-12);
  assert.ok(Math.abs(result.openValueUsdt-275)<1e-9);
});
