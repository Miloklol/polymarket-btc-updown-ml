import type {
  IMarketBookEvent,
  IMarketPriceChangeEvent,
  IMarketStreamEvent,
  IMergedOrderbookBooks,
  IOrderbookOutcome,
  IOrderbookSide,
} from "./orderbookTypes.js";

interface IOutcomeOrderbookState {
  asks: Map<string, string>;
  bids: Map<string, string>;
  initialized: boolean;
}

interface IBufferedEvent {
  event: IMarketStreamEvent;
  timestampMs: number;
}

const createOutcomeState = (): IOutcomeOrderbookState => ({
  asks: new Map<string, string>(),
  bids: new Map<string, string>(),
  initialized: false,
});

const normalizePriceKey = (price: string): string => Number.parseFloat(price).toString();

const buildLevels = (sideLevels: Map<string, string>) =>
  Array.from(sideLevels.entries(), ([price, size]) => ({ price, size }));

const applyBook = (state: IOutcomeOrderbookState, event: IMarketBookEvent): void => {
  state.asks = new Map(event.asks.map((l) => [normalizePriceKey(l.price), l.size]));
  state.bids = new Map(event.bids.map((l) => [normalizePriceKey(l.price), l.size]));
  state.initialized = true;
};

const applyPriceLevel = (
  state: IOutcomeOrderbookState,
  side: IOrderbookSide,
  price: string,
  size: string,
): void => {
  const key = normalizePriceKey(price);
  if (Number.parseFloat(size) === 0) {
    state[side].delete(key);
  } else {
    state[side].set(key, size);
  }
};

export class OrderbookState {
  private readonly outcomeByAssetId: Map<string, IOrderbookOutcome>;
  private buffer: IBufferedEvent[] = [];

  constructor(assetIds: { up: string; down: string }) {
    this.outcomeByAssetId = new Map<string, IOrderbookOutcome>([
      [assetIds.up, "up"],
      [assetIds.down, "down"],
    ]);
  }

  addEvent(event: IMarketStreamEvent, timestampMs: number): void {
    this.buffer.push({ event, timestampMs });
  }

  isReady(): boolean {
    let hasUp = false;
    let hasDown = false;
    for (const { event } of this.buffer) {
      if (event.eventType !== "book") continue;
      const outcome = this.outcomeByAssetId.get(event.assetId);
      if (outcome === "up") hasUp = true;
      if (outcome === "down") hasDown = true;
      if (hasUp && hasDown) return true;
    }
    return false;
  }

  // Returns the orderbook state reflecting only events with timestampMs <= targetMs.
  // Each outcome uses its most recent book event <= targetMs as baseline, then applies
  // subsequent price_change events for that outcome up to targetMs.
  buildMergedBooksAt(targetMs: number): IMergedOrderbookBooks | null {
    const states: Record<IOrderbookOutcome, IOutcomeOrderbookState> = {
      up: createOutcomeState(),
      down: createOutcomeState(),
    };

    for (const outcome of ["up", "down"] as IOrderbookOutcome[]) {
      let lastBookIdx = -1;
      for (let i = this.buffer.length - 1; i >= 0; i--) {
        const { event, timestampMs } = this.buffer[i]!;
        if (timestampMs > targetMs) continue;
        if (event.eventType === "book" && this.outcomeByAssetId.get(event.assetId) === outcome) {
          lastBookIdx = i;
          break;
        }
      }
      if (lastBookIdx === -1) return null;

      const bookEvent = this.buffer[lastBookIdx]!;
      const bookTimestampMs = bookEvent.timestampMs;
      applyBook(states[outcome], bookEvent.event as IMarketBookEvent);

      for (let i = lastBookIdx + 1; i < this.buffer.length; i++) {
        const { event, timestampMs } = this.buffer[i]!;
        // Skip events with server_ts <= book: they arrived late but the book already
        // incorporates them. Applying them again would corrupt the orderbook state.
        if (timestampMs > targetMs || timestampMs <= bookTimestampMs || event.eventType !== "price_change") continue;
        for (const change of (event as IMarketPriceChangeEvent).changes) {
          if (this.outcomeByAssetId.get(change.assetId) !== outcome) continue;
          const side = change.side === "BUY" ? "bids" : "asks";
          applyPriceLevel(states[outcome], side, change.price, change.size);
        }
      }
    }

    return {
      up: { asks: buildLevels(states.up.asks), bids: buildLevels(states.up.bids) },
      down: { asks: buildLevels(states.down.asks), bids: buildLevels(states.down.bids) },
    };
  }

  getLastEventTimestampAt(targetMs: number): number {
    let last = 0;
    for (const { timestampMs } of this.buffer) {
      if (timestampMs <= targetMs && timestampMs > last) last = timestampMs;
    }
    return last;
  }

  // Prune events that are superseded by a later book for the same outcome.
  // Keeps the most recent book event per outcome (and everything after it).
  pruneThrough(targetMs: number): void {
    let minSafeTs = Number.MAX_SAFE_INTEGER;
    for (const outcome of ["up", "down"] as IOrderbookOutcome[]) {
      let lastBookTs = -1;
      for (const { event, timestampMs } of this.buffer) {
        if (timestampMs > targetMs) continue;
        if (event.eventType === "book" && this.outcomeByAssetId.get(event.assetId) === outcome) {
          lastBookTs = timestampMs;
        }
      }
      if (lastBookTs === -1) return;
      if (lastBookTs < minSafeTs) minSafeTs = lastBookTs;
    }
    this.buffer = this.buffer.filter(({ timestampMs }) => timestampMs >= minSafeTs);
  }

  reset(): void {
    this.buffer = [];
  }
}
