import { saveRtKline, type IRtKline } from "./saveRtKline.js";

const WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";
const RECONNECT_DELAY_MS = 3_000;

// Force-finalize any candle that is FORCE_CLOSE_GRACE_MS past its second boundary.
// Without this, a quiet next-second delays finalization by 1-4s.
// Timer runs every TIMER_INTERVAL_MS; effective max latency ≈ grace + interval.
const FORCE_CLOSE_GRACE_MS = 120;
const TIMER_INTERVAL_MS    = 10;

interface IAccum {
  openTime: number;
  open: number; high: number; low: number; close: number;
  volume: number; quoteVolume: number; trades: number;
  takerBuyBase: number; takerBuyQuote: number;
}

function fmt8(n: number): string { return n.toFixed(8); }
function fmt2(n: number): string { return n.toFixed(2); }

function accumToKline(a: IAccum, savedAtMs: number): IRtKline {
  return {
    openTime: a.openTime,
    openPrice: fmt2(a.open), highPrice: fmt2(a.high),
    lowPrice: fmt2(a.low),   closePrice: fmt2(a.close),
    volume: fmt8(a.volume),  quoteVolume: fmt2(a.quoteVolume),
    trades: a.trades,
    takerBuyBase: fmt8(a.takerBuyBase), takerBuyQuote: fmt2(a.takerBuyQuote),
    savedAtMs,
  };
}

function tradeSecond(ms: number): number {
  return Math.floor(ms / 1000) * 1000;
}

function makeGapCandle(openTime: number, price: number): IAccum {
  return {
    openTime, open: price, high: price, low: price, close: price,
    volume: 0, quoteVolume: 0, trades: 0, takerBuyBase: 0, takerBuyQuote: 0,
  };
}

function processTrade(
  accum: IAccum | null,
  tradeTimeMs: number, price: number, qty: number, isBuyerMaker: boolean,
  firstTradeId: number, lastTradeId: number,
): { finalized: IAccum[]; current: IAccum } {
  const sec        = tradeSecond(tradeTimeMs);
  const tradeCount = lastTradeId - firstTradeId + 1;
  const tbb        = isBuyerMaker ? 0 : qty;
  const tbq        = isBuyerMaker ? 0 : qty * price;

  if (accum === null || sec !== accum.openTime) {
    const current: IAccum = {
      openTime: sec, open: price, high: price, low: price, close: price,
      volume: qty, quoteVolume: qty * price, trades: tradeCount,
      takerBuyBase: tbb, takerBuyQuote: tbq,
    };
    if (accum === null) return { finalized: [], current };

    const finalized: IAccum[] = [accum];
    const prevClose = accum.close;
    for (let t = accum.openTime + 1000; t < sec; t += 1000) {
      finalized.push(makeGapCandle(t, prevClose));
    }
    return { finalized, current };
  }

  if (price > accum.high) accum.high = price;
  if (price < accum.low)  accum.low  = price;
  accum.close       = price;
  accum.volume      += qty;
  accum.quoteVolume += qty * price;
  accum.trades      += tradeCount;
  accum.takerBuyBase  += tbb;
  accum.takerBuyQuote += tbq;
  return { finalized: [], current: accum };
}

function saveFinalized(
  candles: IAccum[],
  saveErrors: { n: number },
  onError: (e: Error) => void,
  tag = "[RT]",
): void {
  for (const fin of candles) {
    const savedAtMs = Date.now();
    const latency   = savedAtMs - (fin.openTime + 999);
    const t         = fin.trades === 0 ? "[RT-GAP]" : tag;
    console.log(
      `${t} candle=${new Date(fin.openTime).toISOString().slice(11, 19)}` +
      ` trades=${fin.trades} close=${fmt2(fin.close)} latency=${latency}ms`,
    );
    saveRtKline(accumToKline(fin, savedAtMs)).catch((err) => {
      saveErrors.n++;
      console.error("[TRADE-STREAM] save error:", err);
      if (saveErrors.n > 10) onError(new Error("too many save errors"));
    });
  }
}

export function startTradeStream(onError: (err: Error) => void): () => void {
  let ws: WebSocket | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let forceTimer:     ReturnType<typeof setInterval> | null = null;
  let stopped       = false;
  let accum: IAccum | null = null;
  const saveErrors  = { n: 0 };

  // ── Force-finalize timer ──────────────────────────────────────────────────
  // Runs every TIMER_INTERVAL_MS ms. If the current accumulator is
  // FORCE_CLOSE_GRACE_MS past its second boundary, finalizes immediately.
  // Eliminates multi-second latency on quiet next-seconds (was p95=1507ms).
  // JS is single-threaded: timer and message handler never run concurrently,
  // so clearing accum=null before the async save avoids double-finalization.
  const startForceTimer = () => {
    forceTimer = setInterval(() => {
      if (accum === null) return;
      const overdue = Date.now() - (accum.openTime + 1000 + FORCE_CLOSE_GRACE_MS);
      if (overdue < 0) return;

      const fin = accum;
      accum = null; // clear first — message handler will start fresh accumulator

      const savedAtMs = Date.now();
      const latency   = savedAtMs - (fin.openTime + 999);
      console.log(
        `[RT-TIMER] candle=${new Date(fin.openTime).toISOString().slice(11, 19)}` +
        ` trades=${fin.trades} close=${fmt2(fin.close)}` +
        ` latency=${latency}ms overdue=${overdue}ms`,
      );
      saveRtKline(accumToKline(fin, savedAtMs)).catch((err) => {
        saveErrors.n++;
        console.error("[TRADE-STREAM] save error:", err);
        if (saveErrors.n > 10) onError(new Error("too many save errors"));
      });
    }, TIMER_INTERVAL_MS);
  };

  const connect = () => {
    if (stopped) return;
    ws = new WebSocket(WS_URL);

    ws.addEventListener("open", () => {
      console.log("[TRADE-STREAM] Connected to btcusdt@aggTrade");
      accum = null;
    });

    ws.addEventListener("message", (event) => {
      const msg = JSON.parse(event.data as string);
      if (msg.e !== "aggTrade") return;

      const price  = parseFloat(msg.p);
      const qty    = parseFloat(msg.q);

      // accum may be null if timer already force-finalized the previous candle
      const result = processTrade(accum, msg.T, price, qty, msg.m, msg.f, msg.l);
      accum = result.current;

      if (result.finalized.length > 0) {
        saveFinalized(result.finalized, saveErrors, onError);
      }
    });

    ws.addEventListener("close", (event) => {
      if (stopped) return;
      console.warn(
        `[TRADE-STREAM] Disconnected (code=${event.code}),` +
        ` reconnecting in ${RECONNECT_DELAY_MS}ms`,
      );
      reconnectTimer = setTimeout(connect, RECONNECT_DELAY_MS);
    });

    ws.addEventListener("error", () => {
      console.error("[TRADE-STREAM] WebSocket error");
      onError(new Error("aggTrade WebSocket error"));
    });
  };

  startForceTimer();
  connect();

  return () => {
    stopped = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    if (forceTimer)     clearInterval(forceTimer);
    ws?.close();
  };
}
