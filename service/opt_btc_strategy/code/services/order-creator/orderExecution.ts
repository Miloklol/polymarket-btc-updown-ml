import type { OpenOrder, OrderResponse, Trade } from "@polymarket/clob-client-v2";
import { getClobClient } from "./clobClient.js";

export interface IOrderExecutionDetails {
  orderFound: boolean;
  rawStatus: string;
  reportedSizeMatched: number;
  actualSizeMatched: number;
  actualCashSpent: number;
  avgFillPrice: number | null;
  feesPaid: number | null;
}

export interface IRecoveredOpenOrder {
  orderId: string;
  rawStatus: string;
}

const PRICE_TOLERANCE = 1e-9;
const SIZE_TOLERANCE = 1e-4;

const toNumber = (value: string | number | null | undefined): number => {
  if (value === null || value === undefined) return 0;
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : 0;
};

export const calculateTakerFee = (
  size: number,
  price: number,
  feeRateBps: number,
): number => {
  if (size <= 0 || price <= 0 || feeRateBps <= 0) return 0;
  const feeRate = feeRateBps > 1 ? feeRateBps / 10_000 : feeRateBps;
  return size * feeRate * price * (1 - price);
};

const parseTradeTimestampMs = (value: string | null | undefined): number => {
  if (!value) return 0;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : 0;
};

const buildTradeQueryAfter = (afterMs: number): string =>
  String(Math.floor(Math.max(afterMs, 0) / 1000));

const loadTrade = async (tradeId: string): Promise<Trade | null> => {
  const clob = await getClobClient();
  const trades = await clob.getTrades({ id: tradeId }, true);
  return trades.find((trade) => trade.id === tradeId) ?? null;
};

const getMatchedTradeSlice = (
  order: OpenOrder,
  trade: Trade,
): { matchedAmount: number; matchedPrice: number; matchedFee: number } | null => {
  if (trade.taker_order_id === order.id) {
    const matchedAmount = toNumber(trade.size);
    const matchedPrice = toNumber(trade.price);
    return {
      matchedAmount,
      matchedPrice,
      matchedFee: calculateTakerFee(
        matchedAmount,
        matchedPrice,
        toNumber(trade.fee_rate_bps),
      ),
    };
  }

  const makerMatch = trade.maker_orders.find(
    (makerOrder) => makerOrder.order_id === order.id,
  );
  if (!makerMatch) {
    return null;
  }

  return {
    matchedAmount: toNumber(makerMatch.matched_amount),
    matchedPrice: toNumber(makerMatch.price),
    matchedFee: calculateTakerFee(
      toNumber(makerMatch.matched_amount),
      toNumber(makerMatch.price),
      toNumber(makerMatch.fee_rate_bps),
    ),
  };
};

const aggregateMatchedSlices = (
  matchedSlices: Array<{ matchedAmount: number; matchedPrice: number; matchedFee: number }>,
): Pick<
  IOrderExecutionDetails,
  "actualSizeMatched" | "actualCashSpent" | "avgFillPrice" | "feesPaid"
> => {
  const actualSizeMatched = matchedSlices.reduce(
    (sum, matchedSlice) => sum + matchedSlice.matchedAmount,
    0,
  );
  const matchedNotional = matchedSlices.reduce(
    (sum, matchedSlice) =>
      sum + matchedSlice.matchedAmount * matchedSlice.matchedPrice,
    0,
  );
  const feesPaid = matchedSlices.reduce(
    (sum, matchedSlice) => sum + matchedSlice.matchedFee,
    0,
  );

  return {
    actualSizeMatched,
    actualCashSpent: matchedNotional + feesPaid,
    avgFillPrice:
      actualSizeMatched > 0 ? matchedNotional / actualSizeMatched : null,
    feesPaid,
  };
};

const aggregateTradesForOrder = async (
  order: OpenOrder | null | undefined,
): Promise<
  Pick<
    IOrderExecutionDetails,
    "actualSizeMatched" | "actualCashSpent" | "avgFillPrice" | "feesPaid"
  >
> => {
  if (!order) {
    return {
      actualSizeMatched: 0,
      actualCashSpent: 0,
      avgFillPrice: null,
      feesPaid: null,
    };
  }

  const tradeIds = Array.from(new Set(order.associate_trades ?? []));
  if (tradeIds.length === 0) {
    return {
      actualSizeMatched: 0,
      actualCashSpent: 0,
      avgFillPrice: null,
      feesPaid: null,
    };
  }

  const trades = (await Promise.all(tradeIds.map((tradeId) => loadTrade(tradeId))))
    .filter((trade): trade is Trade => trade !== null);

  const matchedSlices = trades
    .map((trade) => getMatchedTradeSlice(order, trade))
    .filter(
      (
        matchedSlice,
      ): matchedSlice is { matchedAmount: number; matchedPrice: number; matchedFee: number } =>
        matchedSlice !== null,
    );

  return aggregateMatchedSlices(matchedSlices);
};

export const fetchOrderExecutionDetails = async (
  orderId: string,
): Promise<IOrderExecutionDetails> => {
  const clob = await getClobClient();
  const order = await clob.getOrder(orderId);

  if (!order) {
    return {
      orderFound: false,
      rawStatus: "ORDER_STATUS_LIVE",
      reportedSizeMatched: 0,
      actualSizeMatched: 0,
      actualCashSpent: 0,
      avgFillPrice: null,
      feesPaid: null,
    };
  }

  const tradeTotals = await aggregateTradesForOrder(order);

  return {
    orderFound: true,
    rawStatus: String(order.status ?? ""),
    reportedSizeMatched: toNumber(order.size_matched),
    actualSizeMatched: tradeTotals.actualSizeMatched,
    actualCashSpent: tradeTotals.actualCashSpent,
    avgFillPrice: tradeTotals.avgFillPrice,
    feesPaid: tradeTotals.feesPaid,
  };
};

export const executionFromMatchedSubmitResponse = (
  response: Pick<OrderResponse, "status" | "makingAmount" | "takingAmount">,
): IOrderExecutionDetails | null => {
  if (normalizeOrderStatus(response.status) !== "matched") {
    return null;
  }

  const actualCashSpent = toNumber(response.makingAmount);
  const actualSizeMatched = toNumber(response.takingAmount);

  if (actualCashSpent <= 0 || actualSizeMatched <= 0) {
    return null;
  }

  return {
    orderFound: true,
    rawStatus: String(response.status ?? ""),
    reportedSizeMatched: actualSizeMatched,
    actualSizeMatched,
    actualCashSpent,
    avgFillPrice: actualCashSpent / actualSizeMatched,
    feesPaid: null,
  };
};

export const fetchTradeExecutionDetailsForOrderId = async (
  tokenId: string,
  orderId: string,
  afterMs: number,
): Promise<IOrderExecutionDetails> => {
  const clob = await getClobClient();
  const trades = await clob.getTrades(
    {
      asset_id: tokenId,
      after: buildTradeQueryAfter(afterMs),
    },
    true,
  );

  const matchedSlices = trades.flatMap((trade) => {
    if (trade.taker_order_id === orderId) {
      return [
        {
          matchedAmount: toNumber(trade.size),
          matchedPrice: toNumber(trade.price),
          matchedFee: calculateTakerFee(
            toNumber(trade.size),
            toNumber(trade.price),
            toNumber(trade.fee_rate_bps),
          ),
        },
      ];
    }

    const makerMatch = trade.maker_orders.find(
      (makerOrder) => makerOrder.order_id === orderId,
    );
    if (!makerMatch) {
      return [];
    }

    return [
      {
        matchedAmount: toNumber(makerMatch.matched_amount),
        matchedPrice: toNumber(makerMatch.price),
        matchedFee: calculateTakerFee(
          toNumber(makerMatch.matched_amount),
          toNumber(makerMatch.price),
          toNumber(makerMatch.fee_rate_bps),
        ),
      },
    ];
  });

  const aggregated = aggregateMatchedSlices(matchedSlices);

  return {
    orderFound: matchedSlices.length > 0,
    rawStatus:
      matchedSlices.length > 0 ? "ORDER_STATUS_MATCHED" : "ORDER_STATUS_LIVE",
    reportedSizeMatched: aggregated.actualSizeMatched,
    actualSizeMatched: aggregated.actualSizeMatched,
    actualCashSpent: aggregated.actualCashSpent,
    avgFillPrice: aggregated.avgFillPrice,
    feesPaid: aggregated.feesPaid,
  };
};

export const recoverOpenOrderByShape = async (params: {
  tokenId: string;
  price: number;
  size: number;
  createdAtMs: number;
}): Promise<IRecoveredOpenOrder | null> => {
  const clob = await getClobClient();
  const openOrders = await clob.getOpenOrders({ asset_id: params.tokenId }, true);

  const candidates = openOrders.filter((order) => {
    const createdAtDelta = Math.abs(toNumber(order.created_at) - params.createdAtMs);
    return (
      Math.abs(toNumber(order.price) - params.price) <= PRICE_TOLERANCE &&
      Math.abs(toNumber(order.original_size) - params.size) <= SIZE_TOLERANCE &&
      createdAtDelta <= 120_000
    );
  });

  if (candidates.length !== 1) {
    return null;
  }

  return {
    orderId: candidates[0]!.id,
    rawStatus: String(candidates[0]!.status ?? ""),
  };
};

export const recoverRecentTakerTrade = async (params: {
  tokenId: string;
  side: string;
  price: number;
  size: number;
  createdAtMs: number;
}): Promise<IOrderExecutionDetails | null> => {
  const clob = await getClobClient();
  const trades = await clob.getTrades(
    {
      asset_id: params.tokenId,
      after: buildTradeQueryAfter(params.createdAtMs - 60_000),
    },
    true,
  );

  const normalizedSide = params.side.toUpperCase();
  const candidates = trades.filter((trade) => {
    const matchTimeMs = parseTradeTimestampMs(trade.match_time);
    return (
      trade.trader_side === "TAKER" &&
      trade.side === normalizedSide &&
      Math.abs(toNumber(trade.price) - params.price) <= PRICE_TOLERANCE &&
      Math.abs(toNumber(trade.size) - params.size) <= SIZE_TOLERANCE &&
      matchTimeMs >= params.createdAtMs - 60_000 &&
      matchTimeMs <= Date.now() + 5_000
    );
  });

  if (candidates.length !== 1) {
    return null;
  }

  const trade = candidates[0]!;
  const matchedAmount = toNumber(trade.size);
  const matchedPrice = toNumber(trade.price);
  const feesPaid = calculateTakerFee(
    matchedAmount,
    matchedPrice,
    toNumber(trade.fee_rate_bps),
  );

  return {
    orderFound: true,
    rawStatus: "ORDER_STATUS_MATCHED",
    reportedSizeMatched: matchedAmount,
    actualSizeMatched: matchedAmount,
    actualCashSpent: matchedAmount * matchedPrice + feesPaid,
    avgFillPrice: matchedPrice,
    feesPaid,
  };
};

export const normalizeOrderStatus = (
  rawStatus: string | null | undefined,
): "live" | "matched" | "other" => {
  const normalized = String(rawStatus ?? "").toUpperCase();

  if (
    normalized === "ORDER_STATUS_MATCHED" ||
    normalized === "MATCHED"
  ) {
    return "matched";
  }

  if (
    normalized === "ORDER_STATUS_LIVE" ||
    normalized === "LIVE" ||
    normalized === "DELAYED" ||
    normalized === "UNMATCHED"
  ) {
    return "live";
  }

  return "other";
};

export const isExplicitFailureStatus = (
  rawStatus: string | null | undefined,
): boolean => {
  const normalized = String(rawStatus ?? "").toUpperCase();

  return (
    normalized.includes("CANCEL") ||
    normalized.includes("REJECT") ||
    normalized.includes("EXPIRE") ||
    normalized.includes("INVALID") ||
    normalized.includes("FAIL") ||
    normalized.includes("UNFUNDED") ||
    normalized.includes("RESOLVED")
  );
};
