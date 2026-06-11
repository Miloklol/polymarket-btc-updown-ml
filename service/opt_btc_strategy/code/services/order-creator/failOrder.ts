import sqlClient from "../shared/helpers/sqlClient.js";
import type { IPendingOrder } from "./checkPendingOrder.js";
import { releaseAllocation } from "./marketAllocation.js";
import type { IOrderExecutionDetails } from "./orderExecution.js";
import {
  markPredictionFailed,
  staleQueuedPredictionsForMarket,
} from "./predictionLifecycle.js";

export const failOrder = async (
  order: IPendingOrder,
  reason: string,
  execution?: Pick<IOrderExecutionDetails, "actualCashSpent" | "actualSizeMatched" | "avgFillPrice" | "feesPaid">,
): Promise<void> => {
  await sqlClient.unsafe(
    `UPDATE market_positions
     SET status = 'failed',
         size = $2,
         amount = $3,
         actual_size_matched = $2,
         actual_cash_spent = $3,
         avg_fill_price = $4,
         fees_paid = $5,
         failure_reason = $6
     WHERE id = $1`,
    [
      order.id,
      execution?.actualSizeMatched ?? 0,
      execution?.actualCashSpent ?? 0,
      execution?.avgFillPrice ?? null,
      execution?.feesPaid ?? null,
      reason.slice(0, 120),
    ],
  );

  await releaseAllocation(order.market_slug, order.requested_buy_amount);

  const invalidatedCount = await staleQueuedPredictionsForMarket(
    order.market_slug,
  );

  if (order.prediction_id !== null) {
    await markPredictionFailed(order.prediction_id);
  }

  if (invalidatedCount > 0) {
    console.log(
      `[ORDER-CREATOR] Marked ${invalidatedCount} queued prediction(s) as stale for ${order.market_slug} after failure reconciliation`,
    );
  }

  console.log(
    `[ORDER-CREATOR] Order #${order.id} failed (${reason}) on ${order.market_slug}`,
  );
};
