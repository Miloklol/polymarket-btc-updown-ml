import {
  ORDER_CREATOR_HOT_POLL_MS,
  ORDER_CREATOR_HEARTBEAT_INTERVAL_MS,
  ORDER_CREATOR_SYNC_PENDING_INTERVAL_MS,
  ORDER_CREATOR_EXPIRE_STALE_INTERVAL_MS,
} from "../shared/constants/intervals.js";
import { stopScript } from "../shared/utils/stopScript.js";
import { sleep } from "../shared/utils/sleep.js";
import { registerProcessLifecycleLogging } from "../shared/utils/registerProcessLifecycleLogging.js";
import { checkAndCreateTables } from "./checkAndCreateTables.js";
import { getPendingOrders } from "./checkPendingOrder.js";
import { placeOrder } from "./placeOrder.js";
import { reserveAllocationInTransaction } from "./marketAllocation.js";
import {
  markPredictionFailed,
  staleQueuedPredictionsForMarketInTransaction,
} from "./predictionLifecycle.js";
import { claimPrediction, expireStalePredictions } from "./readPrediction.js";
import { syncPendingOrder } from "./syncPendingOrder.js";
import sqlClient from "../shared/helpers/sqlClient.js";
import { getClobClient } from "./clobClient.js";
import { startAllowanceMaintenance } from "./allowanceManager.js";
import { prewarmTokenParams, invalidateTokenParams } from "./tokenParamsCache.js";

registerProcessLifecycleLogging("ORDER-CREATOR");

const MIN_ORDER_AMOUNT = 1;
// Максимум одновременных в работе ордеров (защита от Polymarket rate limits)
const MAX_CONCURRENT_ORDERS = 4;

const normalizeRequestedBuyAmount = (buyAmount: number): number =>
  Math.floor(buyAmount * 100) / 100;

let lastSkipReason = "";
const logSkipOnce = (reason: string) => {
  if (reason !== lastSkipReason) {
    console.log(`[ORDER-CREATOR] ${reason}`);
    lastSkipReason = reason;
  }
};

let cachedMarketSlug: string | null = null;
let inFlightOrders = 0;

const getCurrentMarketFromDB = async (): Promise<{
  slug: string;
  tokenIdUp: string;
  tokenIdDown: string;
} | null> => {
  const rows = await sqlClient.unsafe(
    `SELECT market_slug, token_id_up, token_id_down
     FROM orderbook_snapshots
     ORDER BY ts_ms DESC
     LIMIT 1`,
  );

  if (rows.length === 0) return null;

  const row = rows[0];
  if (!row.token_id_up || !row.token_id_down) return null;

  return {
    slug: row.market_slug,
    tokenIdUp: row.token_id_up,
    tokenIdDown: row.token_id_down,
  };
};

const onMarketChange = (newSlug: string, tokenIdUp: string, tokenIdDown: string): void => {
  if (cachedMarketSlug === newSlug) return;
  console.log(
    `[ORDER-CREATOR] Market change ${cachedMarketSlug ?? "(none)"} → ${newSlug}, ` +
      `prewarming tokenParams`,
  );
  cachedMarketSlug = newSlug;
  invalidateTokenParams(); // старые токены больше не актуальны
  void prewarmTokenParams([tokenIdUp, tokenIdDown]);
};

// HOT PATH: один тик обработки очереди predictions.
// Возвращает true если был обработан claim (можно сразу пробовать ещё).
const processOneClaim = async (market: {
  slug: string;
  tokenIdUp: string;
  tokenIdDown: string;
}): Promise<boolean> => {
  if (inFlightOrders >= MAX_CONCURRENT_ORDERS) {
    return false;
  }

  const prediction = await claimPrediction(market.slug);
  if (!prediction) return false;

  // Валидация — быстрые синхронные проверки до резервирования капитала.
  if (!prediction.trade_dir) {
    await markPredictionFailed(prediction.id);
    logSkipOnce(`Skipping ${prediction.market_slug}: trade_dir is empty`);
    return true;
  }
  if (!prediction.trade_price || prediction.trade_price <= 0) {
    await markPredictionFailed(prediction.id);
    logSkipOnce(
      `Skipping ${prediction.market_slug}: trade_price=${prediction.trade_price} (must be > 0)`,
    );
    return true;
  }

  const requestedBuyAmount = normalizeRequestedBuyAmount(prediction.buy_amount);
  if (requestedBuyAmount < MIN_ORDER_AMOUNT) {
    await markPredictionFailed(prediction.id);
    logSkipOnce(
      `Skipping ${prediction.market_slug}: buy_amount=$${requestedBuyAmount} < min $${MIN_ORDER_AMOUNT}`,
    );
    return true;
  }

  const dir = prediction.trade_dir.toLowerCase();
  const tokenId =
    dir === "up" ? market.tokenIdUp : dir === "down" ? market.tokenIdDown : null;
  if (!tokenId) {
    await markPredictionFailed(prediction.id);
    logSkipOnce(`Skipping: token for outcome "${prediction.trade_dir}" not found`);
    return true;
  }

  lastSkipReason = "";

  // Резервируем allocation + помечаем ВСЕ другие queued этого маркета как stale.
  // Один claim → один ордер; следующие predictions того же маркета должны быть
  // свежее (predict_live генерирует новые каждую секунду).
  const invalidatedCount = await sqlClient.begin(async (sql) => {
    await reserveAllocationInTransaction(sql, prediction.market_slug, requestedBuyAmount);
    return staleQueuedPredictionsForMarketInTransaction(sql, prediction.market_slug);
  });

  if (invalidatedCount > 0) {
    console.log(
      `[ORDER-CREATOR] Marked ${invalidatedCount} queued prediction(s) as stale ` +
        `for ${prediction.market_slug} after reserving capital`,
    );
  }

  console.log(
    `[ORDER-CREATOR] Claim #${prediction.id} (age=${prediction.age_ms}ms) → ${prediction.trade_dir} ` +
      `@ ${prediction.trade_price}, amount=$${requestedBuyAmount.toFixed(2)}, market=${prediction.market_slug}`,
  );

  // FIRE-AND-FORGET: ордер выставляется параллельно с hot loop,
  // не блокирует следующие claim'ы.
  inFlightOrders += 1;
  void placeOrder({
    predictionId: prediction.id,
    marketSlug: prediction.market_slug,
    tokenId,
    outcome: prediction.trade_dir,
    side: "BUY",
    price: prediction.trade_price,
    buyAmount: requestedBuyAmount,
  })
    .catch((error) => {
      console.error(
        `[ORDER-CREATOR] placeOrder threw for prediction #${prediction.id}:`,
        error,
      );
    })
    .finally(() => {
      inFlightOrders -= 1;
    });

  return true;
};

// COLD PATH: syncPendingOrders. Раз в N секунд опрашиваем Polymarket
// и обновляем статусы ордеров. НЕ блокирует hot path.
const syncPendingOrdersBackground = async (): Promise<void> => {
  let pendingOrders;
  try {
    pendingOrders = await getPendingOrders();
  } catch (error) {
    console.error("[ORDER-CREATOR] Failed to fetch pending orders:", error);
    return;
  }
  if (pendingOrders.length === 0) return;

  // Параллельный sync (не sequential как раньше)
  await Promise.allSettled(
    pendingOrders.map((pendingOrder) =>
      syncPendingOrder(pendingOrder).catch((error) => {
        console.error(
          `[ORDER-CREATOR] Failed to reconcile pending order #${pendingOrder.id}:`,
          error,
        );
      }),
    ),
  );
};

const sendHeartbeat = async (): Promise<void> => {
  try {
    const clob = await getClobClient();
    const response = await clob.postHeartbeat();
    console.log(
      `[ORDER-CREATOR] CLOB heartbeat ok${response?.heartbeat_id ? ` id=${response.heartbeat_id}` : ""}`,
    );
  } catch (error) {
    console.error("[ORDER-CREATOR] CLOB heartbeat failed:", error);
  }
};

const expireStalePredictionsBackground = async (slug: string): Promise<void> => {
  try {
    const count = await expireStalePredictions(slug);
    if (count > 0) {
      console.log(`[ORDER-CREATOR] Marked ${count} queued prediction(s) as stale`);
    }
  } catch (error) {
    console.error("[ORDER-CREATOR] expireStalePredictions failed:", error);
  }
};

// Setup cold-path timers (heartbeat, sync, allowance, expire)
const setupColdPathTimers = (
  getMarket: () => { slug: string } | null,
): NodeJS.Timeout[] => {
  const timers: NodeJS.Timeout[] = [];

  // Heartbeat: раз в 30 секунд
  void sendHeartbeat(); // immediate run на старте
  timers.push(setInterval(() => void sendHeartbeat(), ORDER_CREATOR_HEARTBEAT_INTERVAL_MS));

  // Sync pending orders: раз в 1 секунду
  timers.push(setInterval(() => void syncPendingOrdersBackground(), ORDER_CREATOR_SYNC_PENDING_INTERVAL_MS));

  // Expire stale predictions: раз в 1 секунду
  timers.push(
    setInterval(() => {
      const market = getMarket();
      if (market) void expireStalePredictionsBackground(market.slug);
    }, ORDER_CREATOR_EXPIRE_STALE_INTERVAL_MS),
  );

  // Allowance refresher: внутренний таймер на 5 минут + immediate run
  timers.push(startAllowanceMaintenance());

  return timers;
};

const listener = async () => {
  try {
    console.log("START ORDER-CREATOR (hot-path optimized)");

    await checkAndCreateTables();

    // Текущий маркет — обновляется в hot loop, читается из getMarket()
    let currentMarket: {
      slug: string;
      tokenIdUp: string;
      tokenIdDown: string;
    } | null = null;

    const timers = setupColdPathTimers(() => currentMarket);

    // HOT LOOP — быстрый polling predictions с fire-and-forget execution
    while (true) {
      const market = await getCurrentMarketFromDB();
      if (!market) {
        currentMarket = null;
        logSkipOnce("Skipping: no market data in orderbook_snapshots");
        await sleep(ORDER_CREATOR_HOT_POLL_MS);
        continue;
      }

      onMarketChange(market.slug, market.tokenIdUp, market.tokenIdDown);
      currentMarket = market;

      // Дёргаем claim несколько раз подряд если очередь не пуста
      // (но не больше MAX_CONCURRENT_ORDERS in-flight)
      let drainAttempts = 0;
      while (drainAttempts < MAX_CONCURRENT_ORDERS) {
        const claimed = await processOneClaim(market);
        if (!claimed) break;
        drainAttempts += 1;
      }

      if (drainAttempts === 0) {
        logSkipOnce(
          `Waiting for queued should_trade=true prediction for ${market.slug}`,
        );
      } else {
        lastSkipReason = "";
      }

      await sleep(ORDER_CREATOR_HOT_POLL_MS);
    }
  } catch (error) {
    console.error("order-creator error", error);
    stopScript();
  }
};

await listener();
