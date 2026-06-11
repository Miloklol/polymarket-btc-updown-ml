import { OrderType, Side } from "@polymarket/clob-client-v2";
import sqlClient from "../shared/helpers/sqlClient.js";
import { getClobClient } from "./clobClient.js";
import { failOrder } from "./failOrder.js";
import { markPredictionAttempted, markPredictionLive } from "./predictionLifecycle.js";
import {
  executionFromMatchedSubmitResponse,
  isExplicitFailureStatus,
} from "./orderExecution.js";
import { fillOrder } from "./fillOrder.js";
import { syncPendingOrder } from "./syncPendingOrder.js";
import { getTokenParams } from "./tokenParamsCache.js";

export interface IPlaceOrderParams {
  predictionId: number;
  marketSlug: string;
  tokenId: string;
  outcome: string;
  side: "BUY" | "SELL";
  price: number;
  buyAmount: number;
}

// Жёсткий таймаут на createAndPostOrder — защита от зависаний.
// 2 секунды — компромисс между быстрым fail и реальной задержкой Polymarket API.
const ORDER_SUBMIT_TIMEOUT_MS = 2_000;

const fetchLatestFreeCapital = async (): Promise<number | undefined> => {
  const rows = await sqlClient.unsafe(
    `SELECT free_capital
       FROM account_balance
      ORDER BY updated_at DESC
      LIMIT 1`,
  );

  if (rows.length === 0) return undefined;

  const freeCapital = Number(rows[0].free_capital);
  return Number.isFinite(freeCapital) && freeCapital > 0 ? freeCapital : undefined;
};

const withTimeout = async <T>(
  promise: Promise<T>,
  timeoutMs: number,
  errorMessage: string,
): Promise<T> => {
  let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
  const timeoutPromise = new Promise<never>((_, reject) => {
    timeoutHandle = setTimeout(() => reject(new Error(errorMessage)), timeoutMs);
  });
  try {
    return await Promise.race([promise, timeoutPromise]);
  } finally {
    if (timeoutHandle) clearTimeout(timeoutHandle);
  }
};

export const placeOrder = async (params: IPlaceOrderParams): Promise<void> => {
  const clob = await getClobClient();
  const requestedBuyAmount = Math.floor(params.buyAmount * 100) / 100;
  const requestedSize =
    Math.floor((requestedBuyAmount / params.price) * 10_000) / 10_000;
  const now = Date.now();
  const userUSDCBalance = await fetchLatestFreeCapital();

  console.log(
    `[ORDER-CREATOR] Placing limit order: ${params.side} ${params.outcome} ` +
      `$${requestedBuyAmount.toFixed(2)} @ ${params.price.toFixed(4)} (${requestedSize.toFixed(4)} tokens) ` +
      `on ${params.marketSlug} from prediction #${params.predictionId}`,
  );

  const inserted = await sqlClient.unsafe(
    `INSERT INTO market_positions (
        prediction_id,
        market_slug,
        token_id,
        outcome,
        side,
        price,
        size,
        amount,
        requested_buy_amount,
        actual_cash_spent,
        actual_size_matched,
        status,
        created_at
     ) VALUES (
        $1, $2, $3, $4, $5, $6, $7, 0, $8, 0, 0, 'submitting', $9
     )
     RETURNING id`,
    [
      params.predictionId,
      params.marketSlug,
      params.tokenId,
      params.outcome,
      params.side,
      params.price,
      requestedSize,
      requestedBuyAmount,
      now,
    ],
  );
  const positionId = Number(inserted[0].id);

  const pendingOrder = {
    id: positionId,
    market_slug: params.marketSlug,
    token_id: params.tokenId,
    outcome: params.outcome,
    side: params.side,
    price: params.price,
    size: requestedSize,
    amount: 0,
    requested_buy_amount: requestedBuyAmount,
    actual_cash_spent: 0,
    actual_size_matched: 0,
    avg_fill_price: null,
    fees_paid: null,
    prediction_id: params.predictionId,
    polymarket_order_id: null,
    status: "submitting",
    submit_status: null,
    submit_making_amount: null,
    submit_taking_amount: null,
    submit_response_at: null,
    created_at: now,
  } as const;

  await markPredictionAttempted(params.predictionId);

  let response: any;
  let tOrderSentMs: number | null = null;
  try {
    // tickSize и negRisk — из кэша (мгновенно если уже фетчили этот токен).
    // updateBalanceAllowance — НЕ в hot path, запускается отдельным таймером (allowanceManager).
    const { tickSize, negRisk } = await getTokenParams(params.tokenId);

    tOrderSentMs = Date.now();
    response = await withTimeout(
      clob.createAndPostOrder(
        {
          tokenID: params.tokenId,
          price: params.price,
          size: requestedSize,
          side: params.side === "BUY" ? Side.BUY : Side.SELL,
          userUSDCBalance,
        },
        { tickSize, negRisk },
        OrderType.GTC,
        false,
        false,
      ),
      ORDER_SUBMIT_TIMEOUT_MS,
      `createAndPostOrder timeout after ${ORDER_SUBMIT_TIMEOUT_MS}ms`,
    );
  } catch (error) {
    console.error("[ORDER-CREATOR] Polymarket API error:", error);
    await failOrder(
      pendingOrder,
      error instanceof Error ? error.message : "submit_failed",
    );
    return;
  }

  const success = response?.success ?? false;
  const orderId = response?.orderID ?? null;
  const responseStatus = response?.status ?? null;
  const submitMakingAmount =
    response?.makingAmount !== undefined && response?.makingAmount !== null
      ? String(response.makingAmount)
      : null;
  const submitTakingAmount =
    response?.takingAmount !== undefined && response?.takingAmount !== null
      ? String(response.takingAmount)
      : null;
  const submitMakingAmountValue =
    submitMakingAmount !== null ? Number(submitMakingAmount) : null;
  const submitTakingAmountValue =
    submitTakingAmount !== null ? Number(submitTakingAmount) : null;
  const submitResponseAt = Date.now();

  console.log(
    `[ORDER-CREATOR] Order response: success=${success}, status=${responseStatus}, id=${orderId} ` +
      `(submit_ms=${submitResponseAt - tOrderSentMs!})`,
  );

  await sqlClient.unsafe(
    `UPDATE market_positions
     SET polymarket_order_id = $1,
         submit_status = $2,
         submit_making_amount = $3,
         submit_taking_amount = $4,
         submit_response_at = $5,
         t_order_sent_ms = $6
     WHERE id = $7`,
    [
      orderId,
      responseStatus,
      submitMakingAmountValue,
      submitTakingAmountValue,
      submitResponseAt,
      tOrderSentMs,
      positionId,
    ],
  );

  if (!success || !orderId || isExplicitFailureStatus(responseStatus)) {
    const failureReason =
      String(response?.errorMsg || response?.error || "submit_failed");
    await failOrder(
      {
        ...pendingOrder,
        polymarket_order_id: orderId,
        submit_status: responseStatus,
        submit_making_amount: submitMakingAmountValue,
        submit_taking_amount: submitTakingAmountValue,
        submit_response_at: submitResponseAt,
      },
      failureReason,
    );
    return;
  }

  const trackedOrder = {
    ...pendingOrder,
    polymarket_order_id: orderId,
    status: "pending",
    submit_status: responseStatus,
    submit_making_amount: submitMakingAmountValue,
    submit_taking_amount: submitTakingAmountValue,
    submit_response_at: submitResponseAt,
  } as const;

  await sqlClient.unsafe(
    `UPDATE market_positions
     SET status = 'pending'
     WHERE id = $1`,
    [trackedOrder.id],
  );

  // Если ответ от Polymarket уже содержит matched data — fillим сразу.
  const submitExecution = executionFromMatchedSubmitResponse(response);
  if (submitExecution !== null) {
    await fillOrder(trackedOrder, submitExecution);
    return;
  }

  await markPredictionLive(params.predictionId);

  // Первый sync для свежесозданного pending order — может быть filled на момент ответа.
  // В hot path это допустимо (одна доп. API-call), либо передать в cold path syncPendingOrders.
  // Оставляем здесь для немедленного определения статуса.
  void syncPendingOrder(trackedOrder).catch((error) => {
    console.error(
      `[ORDER-CREATOR] Initial sync failed for order ${trackedOrder.polymarket_order_id}:`,
      error,
    );
  });
};
