import sqlClient from "../shared/helpers/sqlClient.js";
import type { IPendingOrder } from "./checkPendingOrder.js";
import {
  fetchTradeExecutionDetailsForOrderId,
  fetchOrderExecutionDetails,
  isExplicitFailureStatus,
  normalizeOrderStatus,
  recoverOpenOrderByShape,
  recoverRecentTakerTrade,
} from "./orderExecution.js";
import { fillOrder } from "./fillOrder.js";
import { failOrder } from "./failOrder.js";
import {
  markPredictionLive,
  markPredictionSubmitUnknown,
} from "./predictionLifecycle.js";

const SUBMIT_RECOVERY_GRACE_MS = 5_000;
const ORDER_RECOVERY_GRACE_MS = 30_000;

const updatePendingMetrics = async (
  orderId: number,
  execution: Awaited<ReturnType<typeof fetchOrderExecutionDetails>>,
): Promise<void> => {
  await sqlClient.unsafe(
    `UPDATE market_positions
     SET size = $2,
         amount = $3,
         actual_size_matched = $2,
         actual_cash_spent = $3,
         avg_fill_price = $4,
         fees_paid = $5,
         failure_reason = NULL
     WHERE id = $1`,
    [
      orderId,
      execution.actualSizeMatched,
      execution.actualCashSpent,
      execution.avgFillPrice,
      execution.feesPaid,
    ],
  );
};

const shouldTreatAsMissingOrder = (error: unknown): boolean => {
  const message =
    error instanceof Error ? error.message : String(error ?? "unknown");
  const lowered = message.toLowerCase();
  return lowered.includes("404") || lowered.includes("not found");
};

const executionFromStoredSubmit = (order: IPendingOrder) => {
  if (normalizeOrderStatus(order.submit_status) !== "matched") {
    return null;
  }

  if (
    order.submit_making_amount === null ||
    order.submit_taking_amount === null ||
    order.submit_making_amount <= 0 ||
    order.submit_taking_amount <= 0
  ) {
    return null;
  }

  return {
    orderFound: true,
    rawStatus: order.submit_status ?? "ORDER_STATUS_MATCHED",
    reportedSizeMatched: order.submit_taking_amount,
    actualSizeMatched: order.submit_taking_amount,
    actualCashSpent: order.submit_making_amount,
    avgFillPrice: order.submit_making_amount / order.submit_taking_amount,
    feesPaid: null,
  } as const;
};

const markOrderSubmitUnknown = async (order: IPendingOrder): Promise<void> => {
  if (order.status !== "submit_unknown") {
    await sqlClient.unsafe(
      `UPDATE market_positions
       SET status = 'submit_unknown',
           failure_reason = 'submit_unknown'
       WHERE id = $1`,
      [order.id],
    );
  }

  if (order.prediction_id !== null) {
    await markPredictionSubmitUnknown(order.prediction_id);
  }
};

const promoteOrderToPending = async (
  order: IPendingOrder,
  polymarketOrderId: string,
  submitStatus: string | null,
): Promise<IPendingOrder> => {
  await sqlClient.unsafe(
    `UPDATE market_positions
     SET status = 'pending',
         polymarket_order_id = $2,
         submit_status = COALESCE($3, submit_status),
         failure_reason = NULL
     WHERE id = $1`,
    [order.id, polymarketOrderId, submitStatus],
  );

  if (order.prediction_id !== null) {
    await markPredictionLive(order.prediction_id);
  }

  return {
    ...order,
    status: "pending",
    polymarket_order_id: polymarketOrderId,
    submit_status: submitStatus ?? order.submit_status,
  };
};

const recoverOrderWithoutId = async (order: IPendingOrder): Promise<void> => {
  if (Date.now() - order.created_at < SUBMIT_RECOVERY_GRACE_MS) {
    return;
  }

  const recoveredOpenOrder = await recoverOpenOrderByShape({
    tokenId: order.token_id,
    price: order.price,
    size: order.size,
    createdAtMs: order.created_at,
  });

  if (recoveredOpenOrder !== null) {
    await syncPendingOrder(
      await promoteOrderToPending(
        order,
        recoveredOpenOrder.orderId,
        recoveredOpenOrder.rawStatus,
      ),
    );
    return;
  }

  const recoveredTrade = await recoverRecentTakerTrade({
    tokenId: order.token_id,
    side: order.side,
    price: order.price,
    size: order.size,
    createdAtMs: order.created_at,
  });

  if (recoveredTrade !== null) {
    await fillOrder(
      {
        ...order,
        status: "pending",
      },
      recoveredTrade,
    );
    return;
  }

  await markOrderSubmitUnknown(order);
};

export const syncPendingOrder = async (
  order: IPendingOrder,
): Promise<void> => {
  const polymarketOrderId = order.polymarket_order_id;
  if (!polymarketOrderId) {
    await recoverOrderWithoutId(order);
    return;
  }

  const storedSubmitExecution = executionFromStoredSubmit(order);
  if (order.status === "submitting" && storedSubmitExecution !== null) {
    await fillOrder(
      {
        ...order,
        status: "pending",
      },
      storedSubmitExecution,
    );
    return;
  }

  if (
    order.status !== "pending" &&
    normalizeOrderStatus(order.submit_status) === "live"
  ) {
    order = await promoteOrderToPending(
      order,
      polymarketOrderId,
      order.submit_status,
    );
  }

  let execution: Awaited<ReturnType<typeof fetchOrderExecutionDetails>>;
  try {
    execution = await fetchOrderExecutionDetails(polymarketOrderId);
  } catch (error) {
    if (shouldTreatAsMissingOrder(error)) {
      const recoveredExecution = await fetchTradeExecutionDetailsForOrderId(
        order.token_id,
        polymarketOrderId,
        order.created_at - 60_000,
      );

      if (recoveredExecution.actualSizeMatched > 0) {
        await fillOrder(order, recoveredExecution);
        return;
      }

      if (storedSubmitExecution !== null) {
        await fillOrder(order, storedSubmitExecution);
        return;
      }

      if (Date.now() - order.created_at >= ORDER_RECOVERY_GRACE_MS) {
        await markOrderSubmitUnknown(order);
      }
      return;
    }

    console.error(
      `[ORDER-CREATOR] Failed to sync order ${order.polymarket_order_id}:`,
      error,
    );
    return;
  }

  if (!execution.orderFound) {
    const recoveredExecution = await fetchTradeExecutionDetailsForOrderId(
      order.token_id,
      polymarketOrderId,
      order.created_at - 60_000,
    );

    if (recoveredExecution.actualSizeMatched > 0) {
      await fillOrder(order, recoveredExecution);
      return;
    }

    if (storedSubmitExecution !== null) {
      await fillOrder(order, storedSubmitExecution);
      return;
    }

    if (Date.now() - order.created_at >= ORDER_RECOVERY_GRACE_MS) {
      await markOrderSubmitUnknown(order);
    }

    return;
  }

  await updatePendingMetrics(order.id, execution);

  const normalizedStatus = normalizeOrderStatus(execution.rawStatus);
  if (normalizedStatus === "live") {
    return;
  }

  if (
    execution.reportedSizeMatched > 0 &&
    execution.actualSizeMatched + 1e-9 < execution.reportedSizeMatched
  ) {
    console.log(
      `[ORDER-CREATOR] Waiting for trade rows for ${order.polymarket_order_id}: reported=${execution.reportedSizeMatched.toFixed(4)} actual=${execution.actualSizeMatched.toFixed(4)}`,
    );
    return;
  }

  if (execution.actualSizeMatched > 0) {
    await fillOrder(order, execution);
    return;
  }

  if (storedSubmitExecution !== null) {
    await fillOrder(order, storedSubmitExecution);
    return;
  }

  if (isExplicitFailureStatus(execution.rawStatus)) {
    await failOrder(
      order,
      execution.rawStatus || "ORDER_STATUS_INVALID",
      execution,
    );
    return;
  }

  if (Date.now() - order.created_at >= ORDER_RECOVERY_GRACE_MS) {
    await markOrderSubmitUnknown(order);
  }
};
