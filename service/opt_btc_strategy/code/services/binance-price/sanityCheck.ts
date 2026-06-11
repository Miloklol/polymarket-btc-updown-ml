import sqlClient from "../shared/helpers/sqlClient.js";

// Runs every INTERVAL_MS: compares binance_kline_rt vs binance_kline for the last WINDOW_S seconds.
// Logs latency stats and price/volume diffs.

const INTERVAL_MS = 60_000;
const WINDOW_S    = 120;

interface ISanityRow {
  open_time:    string;
  rt_close:     string;
  kl_close:     string;
  rt_vol:       string;
  kl_vol:       string;
  latency_ms:   string;
}

async function runCheck(): Promise<void> {
  try {
    const rows = await sqlClient.unsafe<ISanityRow[]>(`
      SELECT
        rt.open_time::text,
        rt.close_price::text          AS rt_close,
        k.close_price::text           AS kl_close,
        rt.volume::text               AS rt_vol,
        k.volume::text                AS kl_vol,
        (rt.saved_at_ms - rt.open_time - 999)::text AS latency_ms
      FROM binance_kline_rt rt
      JOIN binance_kline k ON k.open_time = rt.open_time
      WHERE rt.open_time >= extract(epoch from now())::bigint * 1000 - ${WINDOW_S * 1000}
      ORDER BY rt.open_time DESC
    `);

    if (rows.length === 0) {
      console.log("[SANITY] No overlapping rows yet (kline table may lag behind rt)");
      return;
    }

    let sumLatency = 0, maxLatency = 0;
    let maxCloseDiff = 0, maxVolDiff = 0;
    let badRows = 0;

    for (const r of rows) {
      const lat   = parseInt(r.latency_ms);
      const rtC   = parseFloat(r.rt_close);
      const klC   = parseFloat(r.kl_close);
      const rtV   = parseFloat(r.rt_vol);
      const klV   = parseFloat(r.kl_vol);
      const cDiff = klC > 0 ? Math.abs(rtC - klC) / klC * 100 : 0;
      const vDiff = klV > 0 ? Math.abs(rtV - klV) / klV * 100 : 0;

      sumLatency   += lat;
      if (lat   > maxLatency)   maxLatency   = lat;
      if (cDiff > maxCloseDiff) maxCloseDiff = cDiff;
      if (vDiff > maxVolDiff)   maxVolDiff   = vDiff;
      if (cDiff > 0.05 || vDiff > 1.0) badRows++;
    }

    const avgLatency = Math.round(sumLatency / rows.length);
    const ok = badRows === 0 && maxLatency < 500;

    console.log(
      `[SANITY] rows=${rows.length} avg_latency=${avgLatency}ms max_latency=${maxLatency}ms` +
      ` max_close_diff=${maxCloseDiff.toFixed(4)}% max_vol_diff=${maxVolDiff.toFixed(2)}%` +
      ` bad_rows=${badRows} status=${ok ? "OK" : "WARN"}`
    );

    if (badRows > 0) {
      // Log the first bad row for debugging
      for (const r of rows) {
        const rtC   = parseFloat(r.rt_close);
        const klC   = parseFloat(r.kl_close);
        const cDiff = klC > 0 ? Math.abs(rtC - klC) / klC * 100 : 0;
        if (cDiff > 0.05) {
          console.warn(`[SANITY] BAD: open_time=${r.open_time} rt_close=${r.rt_close} kl_close=${r.kl_close} diff=${cDiff.toFixed(4)}%`);
          break;
        }
      }
    }
  } catch (err) {
    console.error("[SANITY] check failed:", err);
  }
}

export function startSanityCheck(): void {
  // First check after 90s (give kline table time to catch up)
  setTimeout(() => {
    runCheck();
    setInterval(runCheck, INTERVAL_MS);
  }, 90_000);
}
