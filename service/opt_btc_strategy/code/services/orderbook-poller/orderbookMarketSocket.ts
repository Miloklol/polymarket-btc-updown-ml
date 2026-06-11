import { POLYMARKET_MARKET_WS_HOST } from "../shared/constants/config.js";
import type {
  IMarketBookEvent,
  IMarketPriceChange,
  IMarketPriceChangeEvent,
  IMarketStreamEvent,
} from "./orderbookTypes.js";

const ORDERBOOK_SOCKET_HEARTBEAT_MS = 10_000;

interface IMarketSocketCloseInfo {
  code: number;
  reason: string;
  wasClean: boolean;
  shouldReconnect: boolean;
}

interface IStartMarketSocketSessionParams {
  assetIds: string[];
  onEvent: (event: IMarketStreamEvent, receivedAtMs: number) => void;
  onClose: (info: IMarketSocketCloseInfo) => void;
  onError: (error: unknown) => void;
}

export interface IMarketSocketSession {
  close: () => void;
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null;

const readString = (value: unknown): string | null =>
  typeof value === "string" ? value : null;

const readNumberString = (value: unknown): string | null =>
  typeof value === "string" && value.length > 0 && !Number.isNaN(Number.parseFloat(value))
    ? value
    : null;

const readTimestampMs = (value: unknown): number | null => {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }

  if (typeof value === "string" && value.length > 0) {
    const parsed = Number.parseInt(value, 10);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }

  return null;
};

const parseBookEvent = (payload: Record<string, unknown>): IMarketBookEvent | null => {
  const assetId = readString(payload.asset_id);
  const marketId = readString(payload.market);
  const timestampMs = readTimestampMs(payload.timestamp);
  const hash = readString(payload.hash);

  if (!assetId || !marketId || timestampMs === null || !hash) {
    return null;
  }

  const asks = Array.isArray(payload.asks) ? payload.asks : null;
  const bids = Array.isArray(payload.bids) ? payload.bids : null;
  if (!asks || !bids) {
    return null;
  }

  const parsedAsks = asks
    .map((level) => {
      if (!isRecord(level)) return null;
      const price = readNumberString(level.price);
      const size = readNumberString(level.size);
      return price && size ? { price, size } : null;
    })
    .filter((level): level is { price: string; size: string } => level !== null);

  const parsedBids = bids
    .map((level) => {
      if (!isRecord(level)) return null;
      const price = readNumberString(level.price);
      const size = readNumberString(level.size);
      return price && size ? { price, size } : null;
    })
    .filter((level): level is { price: string; size: string } => level !== null);

  return {
    eventType: "book",
    assetId,
    marketId,
    asks: parsedAsks,
    bids: parsedBids,
    timestampMs,
    hash,
  };
};

const parsePriceChange = (value: unknown): IMarketPriceChange | null => {
  if (!isRecord(value)) {
    return null;
  }

  const assetId = readString(value.asset_id);
  const price = readNumberString(value.price);
  const size = readNumberString(value.size);
  const side = readString(value.side);
  const hash = readString(value.hash);
  const bestBid = readNumberString(value.best_bid) ?? "0";
  const bestAsk = readNumberString(value.best_ask) ?? "0";

  if (!assetId || !price || !size || !hash || (side !== "BUY" && side !== "SELL")) {
    return null;
  }

  return {
    assetId,
    price,
    size,
    side,
    hash,
    bestBid,
    bestAsk,
  };
};

const parsePriceChangeEvent = (payload: Record<string, unknown>): IMarketPriceChangeEvent | null => {
  const marketId = readString(payload.market);
  const timestampMs = readTimestampMs(payload.timestamp);
  const rawChanges = Array.isArray(payload.price_changes) ? payload.price_changes : null;

  if (!marketId || timestampMs === null || !rawChanges) {
    return null;
  }

  const changes = rawChanges
    .map(parsePriceChange)
    .filter((change): change is IMarketPriceChange => change !== null);

  if (changes.length === 0) {
    return null;
  }

  return {
    eventType: "price_change",
    marketId,
    timestampMs,
    changes,
  };
};

const parseMarketStreamEvent = (payload: unknown): IMarketStreamEvent | null => {
  if (!isRecord(payload)) {
    return null;
  }

  const eventType = readString(payload.event_type);
  if (eventType === "book") {
    return parseBookEvent(payload);
  }

  if (eventType === "price_change") {
    return parsePriceChangeEvent(payload);
  }

  return null;
};

export const startMarketSocketSession = ({
  assetIds,
  onEvent,
  onClose,
  onError,
}: IStartMarketSocketSessionParams): IMarketSocketSession => {
  let closed = false;
  let heartbeat: ReturnType<typeof setInterval> | null = null;
  const socket = new WebSocket(POLYMARKET_MARKET_WS_HOST);

  const cleanup = (): void => {
    if (heartbeat !== null) {
      clearInterval(heartbeat);
      heartbeat = null;
    }
  };

  const closeSocket = (): void => {
    if (closed) {
      return;
    }

    closed = true;
    cleanup();
    socket.close();
  };

  socket.onopen = () => {
    socket.send(JSON.stringify({
      type: "market",
      assets_ids: assetIds,
    }));

    heartbeat = setInterval(() => {
      if (socket.readyState === WebSocket.OPEN) {
        socket.send("PING");
      }
    }, ORDERBOOK_SOCKET_HEARTBEAT_MS);
  };

  socket.onmessage = (event) => {
    const rawData = typeof event.data === "string" ? event.data : null;
    if (!rawData) {
      return;
    }

    if (rawData === "PING") {
      socket.send("PONG");
      return;
    }

    if (rawData === "PONG") {
      return;
    }

    try {
      const parsedPayload = JSON.parse(rawData) as unknown;
      const parsedEvent = parseMarketStreamEvent(parsedPayload);
      if (!parsedEvent) {
        return;
      }

      onEvent(parsedEvent, Date.now());
    } catch (error) {
      onError(error);
    }
  };

  socket.onerror = () => {
    console.warn("[ORDERBOOK] Market socket emitted an error event");
  };

  socket.onclose = (event) => {
    cleanup();
    onClose({
      code: event.code,
      reason: event.reason,
      wasClean: event.wasClean,
      shouldReconnect: !closed,
    });
    closed = true;
  };

  return {
    close: closeSocket,
  };
};
