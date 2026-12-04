(() => {
  'use strict';

  const stablecoins = new Set(['USD', 'USDT', 'USDC']);
  const optionSides = { 'C:long': '买购', 'C:short': '卖购', 'P:long': '买沽', 'P:short': '卖沽' };

  function numeric(value) {
    if (typeof value !== 'number' && typeof value !== 'string') return null;
    if (typeof value === 'string' && !value.trim()) return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
  }

  function positive(value) {
    const number = numeric(value);
    return number > 0 ? number : null;
  }

  function times(value, multiplier) {
    return value === null || multiplier === null ? null : value * multiplier;
  }

  function originalOptionValues(row, instrument, fills) {
    const created = positive(row.cTime), updated = positive(row.uTime), contracts = Math.abs(numeric(row.pos) ?? 0);
    const ctVal = positive(instrument?.ctVal), multiplier = positive(instrument?.ctMult) ?? 1;
    if (!created || !updated || !contracts || !ctVal || !instrument?.ctValCcy || !Array.isArray(fills)) return null;
    const posSide = String(row.posSide || 'net').toLowerCase();
    const selected = fills.filter(fill => fill.instId === row.instId && String(fill.posSide || 'net').toLowerCase() === posSide &&
      (!fill.mgnMode || fill.mgnMode === row.mgnMode) && Number(fill.fillTime) >= created-1 && Number(fill.fillTime) <= updated)
      .sort((a,b) => Number(a.fillTime)-Number(b.fillTime) || String(a.billId||a.tradeId||'').length-String(b.billId||b.tradeId||'').length || String(a.billId||a.tradeId||'').localeCompare(String(b.billId||b.tradeId||'')));
    if (!selected.length || ![created-1,created].includes(Number(selected[0].fillTime))) return null;
    let quantity=0, native=0, usd=0;
    for (const fill of selected) {
      const size=positive(fill.fillSz);
      if (size === null || !['buy','sell'].includes(fill.side)) return null;
      const next=quantity+(fill.side==='buy'?size:-size);
      if (next===0 || quantity*next<0) { native=0; usd=0; }
      const opened=quantity*next<=0?Math.abs(next):Math.max(0,Math.abs(next)-Math.abs(quantity));
      quantity=next;
      if (!opened) continue;
      const price=positive(fill.fillPx);
      const settlement=instrument.settleCcy || row.ccy;
      const rate=stablecoins.has(settlement)?1:positive(fill.fillIdxPx);
      const usdPrice=positive(fill.fillPxUsd) ?? (price!==null && rate!==null ? price*rate : null);
      native=price===null||native===null?null:native+opened*price;
      usd=usdPrice===null||usd===null?null:usd+opened*usdPrice;
    }
    const expected=posSide==='short'?-contracts:(posSide==='long'?contracts:numeric(row.pos));
    if (expected===null || Math.abs(quantity-expected)>1e-8) return null;
    return {native:times(native,ctVal*multiplier),usd:times(usd,ctVal*multiplier)};
  }

  function build(row, details = {}) {
    const instrument = details.instruments?.get(row.instId);
    const ticker = details.quotes?.get(row.instId);
    const tokens = row.instId.split('-');
    const base = tokens[0];
    const family = instrument?.uly || instrument?.instFamily || tokens.slice(0, 2).join('-');
    const indexCcy = family.split('-')[1]?.replace(/_.*$/, '') || '';
    const isOption = row.instType === 'OPTION';
    const settleCcy = instrument?.settleCcy || row.ccy || (indexCcy === 'USD' ? base : indexCcy);
    const priceCcy = isOption ? settleCcy : (instrument?.quoteCcy || indexCcy);
    const idxPx = positive(details.indexes?.get(family)) ?? positive(row.idxPx);
    function toUsdt(ccy) {
      if (!ccy) return null;
      const rate = positive(details.fx?.get(ccy));
      if (rate !== null) return rate;
      if (stablecoins.has(ccy)) return 1;
      if (ccy === row.ccy && positive(row.usdPx) !== null) return positive(row.usdPx);
      if (ccy === base && stablecoins.has(indexCcy)) return idxPx;
      return null;
    }

    const markPx = positive(row.markPx);
    const valuationPx = markPx ?? positive(ticker?.last) ?? positive(row.last);
    const avgPx = positive(row.avgPx);
    const bidPx = positive(ticker?.bidPx);
    const askPx = positive(ticker?.askPx);
    const contracts = Math.abs(numeric(row.pos) ?? 0);
    const direction = row.posSide === 'short' || (row.posSide !== 'long' && Number(row.pos) < 0) ? 'short' : 'long';
    const sign = direction === 'short' ? -1 : 1;
    const ctVal = positive(instrument?.ctVal);
    const contractCcy = instrument?.ctValCcy;
    const amount = ctVal !== null && contractCcy ? ctVal * (positive(instrument.ctMult) ?? 1) * contracts : null;
    const inverse = !isOption && (instrument?.ctType === 'inverse' || stablecoins.has(contractCcy));
    const sizeReference = valuationPx ?? avgPx;
    const baseAmount = inverse ? (amount === null || sizeReference === null ? null : amount / sizeReference) : amount;
    const positionSize = sign * (baseAmount ?? contracts);
    const sizeCcy = baseAmount === null ? '张' : (inverse ? base : contractCcy);
    const priceFx = toUsdt(priceCcy);
    const original = isOption ? originalOptionValues(row, instrument, details.optionFills?.get(row.instId)) : null;
    const pnlFx = toUsdt(settleCcy);
    const optionKind = isOption ? tokens.at(-1) : '';
    const strike = isOption ? positive(tokens.at(-2)) : null;
    const coinOption = isOption && priceCcy === base;
    let intrinsicValue = null;
    if (strike !== null && idxPx !== null && (optionKind === 'C' || optionKind === 'P')) {
      const intrinsic = Math.max(optionKind === 'C' ? idxPx - strike : strike - idxPx, 0);
      if (coinOption) intrinsicValue = intrinsic / idxPx;
      else if (priceCcy === indexCcy || (stablecoins.has(priceCcy) && stablecoins.has(indexCcy))) intrinsicValue = intrinsic;
    }
    const timeValue = valuationPx === null || intrinsicValue === null ? null : valuationPx - intrinsicValue;

    const upl = numeric(row.upl);
    const reportedUplRatio = numeric(row.uplRatio);
    const initialMargin = positive(row.imr);
    // Match the local terminal's OKX uplRatio; when OPTION rows omit it, use
    // unrealized PnL divided by initial margin as the same percentage basis.
    const uplRatio = reportedUplRatio ?? (isOption && upl !== null && initialMargin !== null ? upl / initialMargin : null);
    const realizedPnl = numeric(row.realizedPnl);
    const marketValueCcy = inverse ? contractCcy : priceCcy;
    let marketValue = inverse ? amount : times(amount, valuationPx);
    const optVal = numeric(row.optVal);
    if (marketValue === null && isOption && optVal !== null) marketValue = Math.abs(optVal);
    const delta = isOption ? numeric(row.deltaPA) : times(baseAmount, sign);
    const theta = isOption ? numeric(row.thetaPA) : null;

    let closeFee = null;
    const fee = numeric(details.fees?.get(row.instId));
    const closePx = (direction === 'long' ? bidPx : askPx) ?? markPx;
    if (fee !== null && fee >= 0 && amount !== null && closePx !== null) {
      if (coinOption) {
        closeFee = times(Math.min(fee, 0.07 * closePx) * amount, priceFx);
      } else if (isOption) {
        const feeBase = idxPx === null ? null : Math.min(fee * idxPx, 0.07 * closePx);
        closeFee = times(times(feeBase, amount), priceFx);
      } else if (inverse) {
        closeFee = times(fee * amount, toUsdt(contractCcy));
      } else {
        closeFee = times(fee * amount * closePx, priceFx);
      }
    }

    return {
      timeValue, timeValueUsdt: times(timeValue, priceFx),
      intrinsicValue, intrinsicValueUsdt: times(intrinsicValue, priceFx),
      bidPx, bidUsdt: times(bidPx, priceFx), askPx, askUsdt: times(askPx, priceFx),
      priceCcy, markPx, avgPx, avgUsdt: isOption ? times(avgPx, priceFx) : null,
      openValueUsdt: isOption ? (original?.usd ?? null) : times(times(avgPx, baseAmount), times(sign, priceFx)),
      optionPremium: isOption ? (original?.native ?? null) : null,
      breakEvenPx: positive(row.bePx), breakEvenCcy: isOption ? indexCcy : priceCcy,
      positionSize, sizeCcy, positionSizeCcy: sizeCcy, contracts, direction,
      optionSides: optionSides[optionKind + ':' + direction] ?? null,
      upl, uplRatio, uplUsdt: times(upl, pnlFx),
      realizedPnl, realizedUsdt: times(realizedPnl, pnlFx), pnlCcy: settleCcy, closeFee,
      marketValue, marketValueCcy, marketValueUsdt: times(marketValue, toUsdt(marketValueCcy)),
      closeFeeUnavailable: fee === null ? '未取得手续费率' : (closePx === null || amount === null ? '缺少平仓估值数据' : ''),
      delta, theta, thetaUsdt: times(theta, pnlFx),
      gamma: isOption ? numeric(row.gammaPA) : null,
      vega: isOption ? numeric(row.vegaPA) : null,
      deltaBs: isOption ? numeric(row.deltaBS) : null,
      gammaBs: isOption ? numeric(row.gammaBS) : null,
      thetaBs: isOption ? numeric(row.thetaBS) : null,
      vegaBs: isOption ? numeric(row.vegaBS) : null
    };
  }

  window.RRPositionMetrics = { build };
})();
