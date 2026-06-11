import { sleep } from "../shared/utils/sleep.js";
import { buildOrderbookSnapshotValues } from "./buildOrderbookSnapshotValues.js";
import type { ICurrentMarket } from "./fetchCurrentMarket.js";
import { startMarketSocketSession, type IMarketSocketSession } from "./orderbookMarketSocket.js";
import { OrderbookState } from "./orderbookState.js";
import type { IMergedOrderbookBooks } from "./orderbookTypes.js";

const ORDERBOOK_SOCKET_RECONNECT_MS = 1_000;
const WS_LAG_WARN_THRESHOLD_MS = 200;

const getTokenIds = (market: ICurrentMarket): { up: string; down: string } => ({
  up: market.tokens.find((token) => token.outcome === "up")?.tokenId ?? "",
  down: market.tokens.find((token) => token.outcome === "down")?.tokenId ?? "",
});

export class LiveMarketOrderbookSession {
  readonly market: ICurrentMarket;
  readonly marketStartMs: number;

  private readonly orderbookState: OrderbookState;
  private readonly tokenIds: { up: string; down: string };
  private readonly sessionLoopPromise: Promise<void>;
  private readonly onFatalError: (error: unknown) => void;
  private socketSession: IMarketSocketSession | null = null;
  private stopped = false;
  private connected = false;

  constructor(market: ICurrentMarket, onFatalError: (error: unknown) => void) {
    this.market = market;
    this.marketStartMs = Number.parseInt(market.slug.split("-").pop() ?? "", 10) * 1000;
    this.onFatalError = onFatalError;
    this.tokenIds = getTokenIds(market);
    this.orderbookState = new OrderbookState(this.tokenIds);
    this.sessionLoopPromise = this.runSessionLoop();
  }

  isReady(): boolean {
    return this.connected && this.orderbookState.isReady();
  }

  getCurrentSnapshotAt(targetMs: number): { values: number[] | null; lastWsEventTimestampMs: number } {
    if (!this.connected) {
      return { values: null, lastWsEventTimestampMs: 0 };
    }

    const books = this.orderbookState.buildMergedBooksAt(targetMs);
    if (!books) {
      return { values: null, lastWsEventTimestampMs: 0 };
    }

    const lastWsEventTimestampMs = this.orderbookState.getLastEventTimestampAt(targetMs);
    return { values: buildOrderbookSnapshotValues(books), lastWsEventTimestampMs };
  }

  getLastWsEventTimestampAt(targetMs: number): number {
    return this.orderbookState.getLastEventTimestampAt(targetMs);
  }

  getCurrentBooksAt(targetMs: number): { books: IMergedOrderbookBooks | null; lastWsEventTimestampMs: number } {
    if (!this.connected) {
      return { books: null, lastWsEventTimestampMs: 0 };
    }
    return {
      books: this.orderbookState.buildMergedBooksAt(targetMs),
      lastWsEventTimestampMs: this.orderbookState.getLastEventTimestampAt(targetMs),
    };
  }

  // Call once per second after the overwrite window has passed to free buffer memory.
  commitThrough(targetMs: number): void {
    this.orderbookState.pruneThrough(targetMs);
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }

    this.stopped = true;
    this.socketSession?.close();
    await this.sessionLoopPromise;
    this.connected = false;
    this.orderbookState.reset();
  }

  private async runSessionLoop(): Promise<void> {
    while (!this.stopped) {
      await this.connectOnce();
      if (this.stopped) {
        break;
      }

      this.connected = false;
      this.orderbookState.reset();
      await sleep(ORDERBOOK_SOCKET_RECONNECT_MS);
    }
  }

  private async connectOnce(): Promise<void> {
    await new Promise<void>((resolve) => {
      this.socketSession = startMarketSocketSession({
        assetIds: [this.tokenIds.up, this.tokenIds.down],
        onEvent: (event, receivedAtMs) => {
          this.connected = true;
          const lag = receivedAtMs - event.timestampMs;
          if (lag > WS_LAG_WARN_THRESHOLD_MS) {
            console.warn(`[ORDERBOOK] High WS lag: ${lag}ms for ${event.eventType}`);
          }
          this.orderbookState.addEvent(event, event.timestampMs);
        },
        onClose: ({ code, reason, shouldReconnect }) => {
          this.socketSession = null;
          this.connected = false;

          if (!this.stopped && shouldReconnect) {
            console.warn(
              `[ORDERBOOK] Market socket closed for ${this.market.slug}: code=${code} reason=${reason || "n/a"}`,
            );
          }

          resolve();
        },
        onError: (error) => {
          this.connected = false;
          this.onFatalError(error);
          this.socketSession?.close();
          resolve();
        },
      });
    });
  }
}
