import sqlClient from "../shared/helpers/sqlClient.js";
import type { IPendingOrder } from "./checkPendingOrder.js";
import { confirmAllocation } from "./marketAllocation.js";
import type { IOrderExecutionDetails } from "./orderExecution.js";
import {
  markPredictionFilled,
  staleQueuedPredictionsForMarket,
} from "./predictionLifecycle.js";

export const fillOrder = async (
  order: IPendingOrder,
  execution: IOrderExecutionDetails,
): Promise<void> => {
  await sqlClient.unsafe(
    `UPDATE market_positions
     SET status = 'filled',
         filled_at = $1,
         size = $2,
         amount = $3,
         actual_size_matched = $2,
         actual_cash_spent = $3,
         avg_fill_price = $4,
         fees_paid = $5,
         failure_reason = NULL
     WHERE id = $6`,
    [
      Date.now(),
      execution.actualSizeMatched,
      execution.actualCashSpent,
      execution.avgFillPrice,
      execution.feesPaid,
      order.id,
    ],
  );

  await confirmAllocation(
    order.market_slug,
    order.requested_buy_amount,
    execution.actualCashSpent,
  );

  const invalidatedCount = await staleQueuedPredictionsForMarket(
    order.market_slug,
  );

  if (order.prediction_id !== null) {
    await markPredictionFilled(order.prediction_id);
  }

  if (invalidatedCount > 0) {
    console.log(
      `[ORDER-CREATOR] Marked ${invalidatedCount} queued prediction(s) as stale for ${order.market_slug} after fill reconciliation`,
    );
  }

  console.log(
    `[ORDER-CREATOR] Order #${order.id} filled: spent=$${execution.actualCashSpent.toFixed(4)} size=${execution.actualSizeMatched.toFixed(4)} on ${order.market_slug}`,
  );
};
