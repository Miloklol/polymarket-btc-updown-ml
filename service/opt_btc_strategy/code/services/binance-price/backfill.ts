import { BINANCE_RETENTION_MS } from "../shared/constants/intervals.js";
import { sleep } from "../shared/utils/sleep.js";
import { fetchKlineBatch } from "./fetchKline.js";
import { saveKline } from "./saveKline.js";

export const backfill = async (): Promise<void> => {
  const now = Date.now();
  const startTime = now - BINANCE_RETENTION_MS;
  let cursor = startTime;
  let totalSaved = 0;

  console.log(`Backfilling klines from ${new Date(startTime).toISOString()}...`);

  while (cursor < now) {
    const klines = await fetchKlineBatch({
      startTime: cursor,
      endTime: now,
    });

    if (klines.length === 0) break;

    for (const kline of klines) {
      await saveKline(kline);
    }

    totalSaved += klines.length;
    cursor = klines[klines.length - 1]!.openTime + 1;

    console.log(`Backfill: ${totalSaved} klines saved, up to ${new Date(cursor).toISOString()}`);

    await sleep(500);
  }

  console.log(`Backfill complete: ${totalSaved} klines`);
};
