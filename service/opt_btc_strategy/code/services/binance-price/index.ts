import { BINANCE_RETENTION_MS } from "../shared/constants/intervals.js";
import { stopScript } from "../shared/utils/stopScript.js";
import { sleep } from "../shared/utils/sleep.js";
import { checkAndCreateTables } from "./checkAndCreateTables.js";
import { checkAndCreateRtTable } from "./checkAndCreateRtTable.js";
import { backfill } from "./backfill.js";
import { pruneOldKlines } from "./pruneOldKlines.js";
import { startKlineStream } from "./streamKline.js";
import { startTradeStream } from "./streamTrades.js";
import { startSanityCheck } from "./sanityCheck.js";

const listener = async () => {
  try {
    console.log("START BINANCE-PRICE");

    await checkAndCreateTables();
    await checkAndCreateRtTable();
    await backfill();

    // Prune old klines every minute
    setInterval(async () => {
      const deleted = await pruneOldKlines({ retentionMs: BINANCE_RETENTION_MS });
      if (deleted > 0) console.log(`Pruned ${deleted} old klines`);
    }, 60_000);

    // kline_1s WS → binance_kline (unchanged, for existing services)
    startKlineStream((err) => {
      console.error("kline stream error", err);
    });

    // aggTrade WS → binance_kline_rt (new real-time table, ~115ms latency)
    startTradeStream((err) => {
      console.error("trade stream fatal error", err);
      stopScript();
    });

    // Sanity check: compare RT vs kline table every 60s
    startSanityCheck();

    await new Promise(() => {});
  } catch (error) {
    console.error("binance-price error", error);
    stopScript();
  }
};

listener();
