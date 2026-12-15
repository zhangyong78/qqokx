(() => {
  'use strict';

  const aliases = {
    BTC: ['比特币', 'bitcoin'], ETH: ['以太坊', 'ethereum'], SOL: ['索拉纳', 'solana'],
    XRP: ['瑞波币', '瑞波', 'ripple'], BNB: ['币安币', 'binance coin'], DOGE: ['狗狗币', 'dogecoin'],
    ADA: ['艾达币', 'cardano'], TRX: ['波场', 'tron'], LINK: ['链克', 'chainlink'], LTC: ['莱特币', 'litecoin'],
    AAPL: ['苹果', '苹果公司', 'apple'], AMZN: ['亚马逊', 'amazon'], GOOGL: ['谷歌', 'google', 'alphabet'],
    GOOG: ['谷歌', 'google', 'alphabet'], MSFT: ['微软', 'microsoft'], NVDA: ['英伟达', 'nvidia'],
    TSLA: ['特斯拉', 'tesla'], META: ['脸书', 'meta', 'facebook'], COIN: ['coinbase'],
    MSTR: ['微策略', 'microstrategy', 'strategy'], PLTR: ['帕兰提尔', 'palantir'], NFLX: ['奈飞', 'netflix'],
    ORCL: ['甲骨文', 'oracle'], AMD: ['超威', 'amd'], INTC: ['英特尔', 'intel'], DIS: ['迪士尼', 'disney'],
    BA: ['波音', 'boeing'], JPM: ['摩根大通', 'jpmorgan'], BABA: ['阿里巴巴', 'alibaba'],
    PDD: ['拼多多', 'pinduoduo'], TSM: ['台积电', 'tsmc'], NIO: ['蔚来', 'nio'],
    XOM: ['埃克森美孚', 'exxon'], WMT: ['沃尔玛', 'walmart'], COST: ['好市多', 'costco'],
    CRM: ['赛富时', 'salesforce'], QCOM: ['高通', 'qualcomm'], AVGO: ['博通', 'broadcom'],
    ABBV: ['艾伯维', 'abbvie'], LLY: ['礼来', 'lilly']
  };
  const stockCodes = new Set([
    'AAPL', 'AMZN', 'GOOGL', 'GOOG', 'MSFT', 'NVDA', 'TSLA', 'META', 'COIN', 'MSTR', 'PLTR', 'NFLX',
    'ORCL', 'AMD', 'INTC', 'DIS', 'BA', 'JPM', 'BABA', 'PDD', 'TSM', 'NIO', 'XOM', 'WMT', 'COST',
    'CRM', 'QCOM', 'AVGO', 'ABBV', 'LLY'
  ]);

  async function request(path, params, signal) {
    const query = new URLSearchParams(params);
    const response = await fetch(`${path}?${query}`, { cache: 'no-store', signal });
    if (!response.ok) throw new Error(`行情服务 HTTP ${response.status}`);
    const payload = await response.json();
    if (payload.code !== '0' || !Array.isArray(payload.data)) {
      throw new Error(payload.msg || 'OKX 公共行情返回异常');
    }
    return payload.data;
  }

  function turnover(ticker) {
    if (!ticker) return 0;
    const quoteVolume = Number(ticker.volCcyQuote24h);
    if (Number.isFinite(quoteVolume) && quoteVolume > 0) return quoteVolume;
    return Number(ticker.volCcy24h || 0) * Number(ticker.last || 0);
  }

  function percentChange(ticker) {
    if (!ticker) return null;
    const last = Number(ticker.last);
    const open = Number(ticker.open24h);
    return Number.isFinite(last) && open > 0 ? (last / open - 1) * 100 : 0;
  }

  function equityCode(instId) {
    return String(instId).replace(/-?USD_UM_XPERP(?:-\d{6})?$/, '').replace(/-$/, '');
  }

  function isEquityXperp(instId) {
    return /^[A-Z0-9]+-?USD_UM_XPERP(?:-\d{6})?$/.test(instId || '');
  }

  function equityName(instrument, code) {
    if (instrument.displayName || instrument.name) return instrument.displayName || instrument.name;
    const names = aliases[code] || [];
    return names.find(name => /[\u4e00-\u9fff]/.test(name)) ||
      names.find(name => /^[a-z]/i.test(name))?.replace(/\b\w/g, char => char.toUpperCase()) || code;
  }

  function catalogRow(instrument, ticker, equity) {
    const code = equity ? equityCode(instrument.instId) : instrument.instId.split('-')[0];
    const change = percentChange(ticker);
    const stockSwap = !equity && isEquityInstrument(instrument);
    return {
      instId: instrument.instId,
      instType: instrument.instType,
      code,
      name: equity || stockSwap ? equityName(instrument, code) : (instrument.displayName || instrument.name || code),
      tickSz: instrument.tickSz || '',
      turnover: turnover(ticker),
      change,
      last: finitePositive(ticker?.last),
      equity: equity || stockSwap,
      tradable: !equity && instrument.state === 'live' && instrument.settleCcy === 'USDT' && instrument.ctType === 'linear'
    };
  }

  function finitePositive(value) {
    const number = Number(value);
    return value !== undefined && value !== null && value !== '' && Number.isFinite(number) && number > 0 ? number : null;
  }

  function isEquityInstrument(instrument) {
    if (instrument.instCategory !== undefined && instrument.instCategory !== null && instrument.instCategory !== '') {
      return String(instrument.instCategory) === '3';
    }
    const category = String(instrument.category ?? instrument.instFamily ?? '').toLowerCase();
    const code = String(instrument.instId || '').split('-')[0].toUpperCase();
    return stockCodes.has(code) || category === '3' || category.includes('equity') || category.includes('stock') || category.includes('tradfi');
  }

  let equityCatalogPromise = null;
  let equityCatalogRows = null;

  async function catalog(signal) {
    const [swaps, swapTickers] = await Promise.all([
      request('/api/v5/public/instruments', { instType: 'SWAP' }, signal),
      request('/api/v5/market/tickers', { instType: 'SWAP' }, signal)
    ]);
    const swapTickerMap = new Map(swapTickers.map(ticker => [ticker.instId, ticker]));
    const rows = swaps
      .filter(item => item.state === 'live' && item.settleCcy === 'USDT' && item.ctType === 'linear' && item.instId.endsWith('-USDT-SWAP'))
      .map(item => {
        const ticker = swapTickerMap.get(item.instId);
        return catalogRow(item, ticker, false);
      });

    return rows.sort((a, b) => b.turnover - a.turnover);
  }

  async function spotCatalog() {
    const [instruments, tickers] = await Promise.all([
      request('/api/v5/public/instruments', { instType: 'SPOT' }),
      request('/api/v5/market/tickers', { instType: 'SPOT' })
    ]);
    const tickerMap = new Map(tickers.map(ticker => [ticker.instId, ticker]));
    return instruments
      .filter(item => item.state === 'live')
      .map(item => catalogRow(item, tickerMap.get(item.instId), false))
      .sort((a, b) => b.turnover - a.turnover);
  }

  async function equities() {
    if (equityCatalogRows) return equityCatalogRows;
    if (!equityCatalogPromise) {
      equityCatalogPromise = Promise.all([
        request('/api/v5/public/instruments', { instType: 'FUTURES' }),
        request('/api/v5/market/tickers', { instType: 'FUTURES' })
      ]).then(([futures, futureTickers]) => {
        const tickerMap = new Map(futureTickers.map(ticker => [ticker.instId, ticker]));
        equityCatalogRows = futures
          .filter(item => item.state === 'live' && item.ruleType === 'xperp' && isEquityXperp(item.instId) && isEquityInstrument(item))
          .map(item => catalogRow(item, tickerMap.get(item.instId), true))
          .sort((a, b) => b.turnover - a.turnover);
        return equityCatalogRows;
      }).catch(error => {
        equityCatalogPromise = null;
        throw error;
      });
    }
    return equityCatalogPromise;
  }

  function normalizeCandles(rows, beforeTs, includeForming = false) {
    const before = Number(beforeTs);
    const unique = new Map();
    const latestFormingTs = includeForming
      ? rows.reduce((latest, row) => row?.[8] === '0' && Number.isFinite(Number(row[0])) ? Math.max(latest, Number(row[0])) : latest, 0)
      : 0;
    for (const row of rows) {
      if (!Array.isArray(row) || (row[8] !== '1' && !(includeForming && row[8] === '0' && Number(row[0]) === latestFormingTs))) continue;
      const [ts, open, high, low, close] = row.slice(0, 5).map(Number);
      if (![ts, open, high, low, close].every(Number.isFinite) || ts <= 0 ||
          open <= 0 || high <= 0 || low <= 0 || close <= 0 || high < low ||
          high < Math.max(open, close) || low > Math.min(open, close)) continue;
      if (Number.isFinite(before) && ts >= before) continue;
      const baseVolume = Number(row[6]);
      const contractVolume = row[5] === undefined || row[5] === null ||
        (typeof row[5] === 'string' && row[5].trim() === '') ? NaN : Number(row[5]);
      unique.set(ts, {
        ts, open, high, low, close,
        volume: Number.isFinite(baseVolume) && baseVolume > 0 ? baseVolume : Number.isFinite(contractVolume) && contractVolume > 0 ? contractVolume : 0,
        avwapVolume: Number.isFinite(contractVolume) && contractVolume >= 0 ? contractVolume : NaN,
        closed: row[8] === '1'
      });
    }
    return [...unique.values()].sort((a, b) => a.ts - b.ts);
  }

  function candleLimit(value) {
    const limit = Math.floor(Number(value));
    return Number.isFinite(limit) && limit > 0 ? Math.min(limit, 300) : 300;
  }

  function normalizeMarkCandles(rows, volumeRows, beforeTs, includeForming = false) {
    const marks = normalizeCandles(rows.map(row => [row[0], row[1], row[2], row[3], row[4], null, '0', '0', row[5]]), beforeTs, includeForming);
    if (!volumeRows) return marks;
    const volumes = new Map(normalizeCandles(volumeRows, beforeTs, includeForming).map(row => [row.ts, row]));
    return marks.map(row => {
      const volume = volumes.get(row.ts);
      return volume ? { ...row, volume: volume.volume, avwapVolume: volume.avwapVolume } : row;
    });
  }

  async function olderCandles(instId, tf, beforeTs, signal, instType) {
    const before = Number(beforeTs);
    if (!instId || !tf || !Number.isFinite(before) || before <= 0) {
      throw new Error('历史K线参数无效');
    }
    const markPrice = instType === 'OPTION';
    const rows = await request(markPrice ? '/api/v5/market/history-mark-price-candles' : '/api/v5/market/history-candles', {
      instId, bar: tf, after: String(Math.floor(before)), limit: markPrice ? '100' : '300'
    }, signal);
    if (!markPrice) return normalizeCandles(rows, before);
    const volumeRows = await request('/api/v5/market/history-candles', {
      instId, bar: tf, after: String(Math.floor(before)), limit: '100'
    }, signal);
    return normalizeMarkCandles(rows, volumeRows, before);
  }

  async function chart(instId, instType, tf, options = {}) {
    const limit = candleLimit(options.limit);
    const markPrice = instType === 'OPTION';
    const markLimit = Math.min(limit, 100);
    const candlePath = markPrice ? '/api/v5/market/mark-price-candles' : '/api/v5/market/candles';
    const candleRequest = request(candlePath, { instId, bar: tf, limit: String(markPrice ? markLimit : limit) }, options.signal);
    if (options.includeMeta === false) {
      const [rows, volumeRows] = await Promise.all([candleRequest, markPrice ? request('/api/v5/market/candles', { instId, bar: tf, limit: String(limit) }, options.signal) : Promise.resolve(null)]);
      return { candles: markPrice ? normalizeMarkCandles(rows, volumeRows, undefined, true) : normalizeCandles(rows, undefined, true) };
    }
    const [candleRows, volumeRows, marks, tickers, underlyingRows] = await Promise.all([
      candleRequest,
      markPrice ? request('/api/v5/market/candles', { instId, bar: tf, limit: String(limit) }, options.signal) : Promise.resolve(null),
      instType === 'SPOT' ? Promise.resolve([]) : request('/api/v5/public/mark-price', { instType, instId }, options.signal),
      request('/api/v5/market/ticker', { instId }, options.signal),
      markPrice ? request('/api/v5/market/index-tickers', { instId: instId.split('-').slice(0, 2).join('-') }, options.signal) : Promise.resolve([])
    ]);
    const ticker = tickers[0] || null;
    const markValue = finitePositive(marks[0]?.markPx);
    return {
      candles: markPrice ? normalizeMarkCandles(candleRows, volumeRows, undefined, true) : normalizeCandles(candleRows, undefined, true),
      mark: markValue,
      last: finitePositive(ticker?.last),
      change: percentChange(ticker),
      underlyingFamily: markPrice ? instId.split('-').slice(0, 2).join('-') : null,
      underlyingRef: finitePositive(underlyingRows[0]?.idxPx)
    };
  }

  function search(rows, query) {
    const needle = String(query || '').trim().toLocaleLowerCase();
    if (!needle) return [...rows].sort((a, b) => b.turnover - a.turnover);
    return rows.filter(row => {
      const code = String(row.code || '').toLocaleLowerCase();
      const names = [row.name, ...(aliases[String(row.code || '').toUpperCase()] || [])]
        .filter(Boolean).map(value => String(value).toLocaleLowerCase());
      return code.startsWith(needle) || names.some(name => name.startsWith(needle));
    }).sort((a, b) => b.turnover - a.turnover);
  }

  async function positionDetails(rows, signal, loadFees) {
    const holdings = [...new Map((rows || []).filter(row => row?.instId && ['OPTION','SWAP','FUTURES'].includes(row.instType)).map(row => [row.instId, row])).values()];
    const instruments = new Map(), quotes = new Map(), indexes = new Map(), fx = new Map(), fees = new Map();
    const byType = new Map(), optionFamilies = new Map();
    for (const row of holdings) {
      if (!byType.has(row.instType)) byType.set(row.instType, new Set());
      byType.get(row.instType).add(row.instId);
      if (row.instType === 'OPTION') {
        const family = row.instId.split('-').slice(0, 2).join('-');
        if (!optionFamilies.has(family)) optionFamilies.set(family, new Set());
        optionFamilies.get(family).add(row.instId);
      }
    }
    const tasks = [];
    for (const [type, ids] of byType) {
      if (type === 'OPTION') continue;
      const params = { instType:type };
      tasks.push((async () => {
        const specs = await productSpecs(type, [...ids], signal);
        specs.forEach(item => instruments.set(item.instId, item));
      })());
      tasks.push((async () => {
        const data = await request('/api/v5/market/tickers', params, signal);
        data.filter(item => ids.has(item.instId)).forEach(item => quotes.set(item.instId, item));
      })());
    }
    for (const [family, ids] of optionFamilies) {
      tasks.push((async () => {
        const [specResult, quoteResult] = await Promise.allSettled([
          productSpecs('OPTION', [...ids], signal),
          request('/api/v5/market/tickers', { instType:'OPTION', instFamily:family }, signal)
        ]);
        if (specResult.status === 'fulfilled') specResult.value.filter(item => ids.has(item.instId)).forEach(item => instruments.set(item.instId, item));
        if (quoteResult.status === 'fulfilled') quoteResult.value.filter(item => ids.has(item.instId)).forEach(item => quotes.set(item.instId, item));
      })());
    }
    await Promise.allSettled(tasks);
    const underlyings = new Set();
    const currencies = new Set();
    for (const row of holdings) {
      const spec = instruments.get(row.instId);
      const underlying = String(spec?.uly || spec?.instFamily || '');
      const indexId = underlying.includes('-') ? underlying : (underlying ? `${underlying}-USD` : '');
      if (indexId && Number(row.idxPx) > 0) indexes.set(indexId, Number(row.idxPx));
      else if (indexId) underlyings.add(indexId);
      const ccy = String(spec?.settleCcy || spec?.ctValCcy || row.instId.split('-')[0] || '');
      if (ccy && ccy !== 'USDT' && !(Number(row.usdPx) > 0)) currencies.add(ccy);
    }
    await Promise.allSettled([
      ...[...underlyings].map(async indexId => {
        const rows = await request('/api/v5/market/index-tickers', { instId:indexId }, signal);
        const px = finitePositive(rows[0]?.idxPx);
        if (px) indexes.set(indexId, px);
      }),
      ...[...currencies].map(async ccy => {
        const rows = await request('/api/v5/market/ticker', { instId:`${ccy}-USDT` }, signal);
        const px = finitePositive(rows[0]?.last);
        if (px) fx.set(ccy, px);
      })
    ]);
    if (loadFees && holdings.length && !signal?.aborted) {
      const families = {};
      for (const row of holdings) {
        const family = String(instruments.get(row.instId)?.instFamily || row.instId.split('-').slice(0, 2).join('-'));
        (families[row.instType] ||= new Set()).add(family);
      }
      try {
        const result = await loadFees(Object.fromEntries(Object.entries(families).map(([type, values]) => [type, [...values]])));
        for (const row of holdings) {
          const spec = instruments.get(row.instId);
          const family = String(spec?.instFamily || row.instId.split('-').slice(0, 2).join('-'));
          const groupId = String(spec?.groupId || '');
          const familyFees = result?.[row.instType]?.[family];
          const cost = groupId ? familyFees?.groups?.[groupId] : familyFees?.uniqueCost;
          if (groupId && typeof cost === 'number' && Number.isFinite(cost) && cost >= 0) fees.set(row.instId, cost);
          else if (!groupId && familyFees?.unique === true && typeof cost === 'number' && Number.isFinite(cost) && cost >= 0) fees.set(row.instId, cost);
        }
      } catch { /* Keep fee lookup failure visible while retaining quote details. */ }
    }
    const missingMarket = holdings.some(row => {
      const quote = quotes.get(row.instId);
      return !instruments.has(row.instId) || !finitePositive(quote?.bidPx) || !finitePositive(quote?.askPx);
    });
    const missingFees = Boolean(loadFees && holdings.some(row => !fees.has(row.instId)));
    const feeStatus = holdings.filter(row => !fees.has(row.instId)).map(row => {
      const spec=instruments.get(row.instId), family=String(spec?.instFamily||row.instId.split('-').slice(0,2).join('-'));
      return `未取得${row.instId}手续费率（${row.instType}/${family}：无精确分组或唯一适用费率）`;
    });
    return { instruments, quotes, indexes, fx, fees, feeStatus, partial: missingMarket || missingFees };
  }

  const instrumentCache = new Map();
  async function productSpecs(type, instIds, signal) {
    const ids = [...new Set(instIds)].filter(Boolean);
    const missing = ids.filter(id => {
      const cached = instrumentCache.get(`${type}:${id}`);
      return !cached || cached.expires <= Date.now();
    });
    // OKX instruments endpoint supports instId; group requests by product type and batch IDs.
    if (missing.length) {
      const families = new Map();
      for (const id of missing) { const family=id.split('-').slice(0,2).join('-'); if(!families.has(family))families.set(family,[]); families.get(family).push(id); }
      await Promise.all([...families].map(async ([family, familyIds]) => {
        const result = await request('/api/v5/public/instruments', { instType:type, instFamily:family }, signal);
        const found = new Map(result.map(item => [item.instId, item]));
        for (const id of familyIds) { const item=found.get(id); if(item)instrumentCache.set(`${type}:${id}`,{item,expires:Date.now()+300000}); }
      }));
    }
    return ids.map(id => instrumentCache.get(`${type}:${id}`)?.item).filter(Boolean);
  }

  async function currencyRate(ccy, signal) {
    const code = String(ccy || '').toUpperCase();
    if (code === 'USDT') return 1;
    if (!/^[A-Z0-9]{2,12}$/.test(code)) throw new Error('结算币种无效');
    const rows = await request('/api/v5/market/ticker', { instId: `${code}-USDT` }, signal);
    const rate = Number(rows[0]?.last);
    if (!(rate > 0) || !Number.isFinite(rate)) throw new Error(`${code}/USDT 报价不可用`);
    return rate;
  }

  window.RRMarket = { catalog, spotCatalog, equities, chart, olderCandles, search, positionDetails, productSpecs, currencyRate };
})();
