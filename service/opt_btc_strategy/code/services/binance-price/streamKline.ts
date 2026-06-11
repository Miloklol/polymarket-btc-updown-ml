import type { IKline } from "./fetchKline.js";
import { saveKline } from "./saveKline.js";

const WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@kline_1s";
const RECONNECT_DELAY_MS = 3_000;

function parseWsKline(k: Record<string, unknown>): IKline {
  return {
    openTime:      k.t as number,
    openPrice:     k.o as string,
    highPrice:     k.h as string,
    lowPrice:      k.l as string,
    closePrice:    k.c as string,
    volume:        k.v as string,
    quoteVolume:   k.q as string,
    trades:        k.n as number,
    takerBuyBase:  k.V as string,
    takerBuyQuote: k.Q as string,
  };
}

export function startKlineStream(onError: (err: Error) => void): () => void {
  let ws: WebSocket | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let stopped = false;

  const connect = () => {
    if (stopped) return;
    ws = new WebSocket(WS_URL);

    ws.addEventListener("open", () => {
      console.log("[BINANCE-WS] Connected to kline_1s stream");
    });

    ws.addEventListener("message", async (event) => {
      try {
        const msg = JSON.parse(event.data as string);
        if (msg.e !== "kline") return;
        const k = msg.k as Record<string, unknown>;
        const kline = parseWsKline(k);
        const isFinal = k.x === true;
        const savedAtMs = isFinal ? Date.now() : undefined;
        if (isFinal) {
          const latency = savedAtMs! - ((k.t as number) + 999);
          console.log(
            `[KLINE-FINAL] candle=${new Date(k.t as number).toISOString().slice(11, 19)}` +
            ` trades=${k.n} latency=${latency}ms`,
          );
        }
        await saveKline(kline, savedAtMs);
      } catch (err) {
        console.error("[BINANCE-WS] message error", err);
      }
    });

    ws.addEventListener("close", (event) => {
      if (stopped) return;
      console.warn(`[BINANCE-WS] Disconnected (code=${event.code}), reconnecting in ${RECONNECT_DELAY_MS}ms...`);
      reconnectTimer = setTimeout(connect, RECONNECT_DELAY_MS);
    });

    ws.addEventListener("error", (event) => {
      console.error("[BINANCE-WS] Error:", event);
      onError(new Error("WebSocket error"));
    });
  };

  connect();

  return () => {
    stopped = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    ws?.close();
  };
}
