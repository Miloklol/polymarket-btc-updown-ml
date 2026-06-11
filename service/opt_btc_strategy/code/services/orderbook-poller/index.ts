import { ORDERBOOK_POLL_INTERVAL_MS, SNAPSHOT_DELAY_MS } from "../shared/constants/intervals.js";
import { stopScript } from "../shared/utils/stopScript.js";
import { sleep } from "../shared/utils/sleep.js";
import { checkAndCreateTables } from "./checkAndCreateTables.js";
import { fetchCurrentMarket, getCurrentMarketSlug, type ICurrentMarket } from "./fetchCurrentMarket.js";
import { LiveMarketOrderbookSession } from "./liveMarketOrderbookSession.js";
import { LateSnapshotWriteError, clearSnapshots, getLatestSnapshotState, saveModelSnapshot, updateModelSnapshot } from "./saveModelSnapshot.js";
import { startHttpServer, type IHttpServer } from "./httpServer.js";

interface IPendingUpdate {
  marketSlug: string;
  targetSecondMs: number;
  lastWsEventTimestampMs: number;
}

let cachedMarket: ICurrentMarket | null = null;
let activeSnapshotMarketSlug: string | null = null;
let activeMarketSession: LiveMarketOrderbookSession | null = null;
let fatalError: unknown = null;
let pendingUpdate: IPendingUpdate | null = null;
let httpServer: IHttpServer | null = null;

const getNextSecondBoundaryMs = (timestampMs: number): number =>
  Math.floor(timestampMs / ORDERBOOK_POLL_INTERVAL_MS) * ORDERBOOK_POLL_INTERVAL_MS + ORDERBOOK_POLL_INTERVAL_MS;

const sleepUntil = async (targetMs: number): Promise<void> => {
  const waitMs = targetMs - Date.now();
  if (waitMs > 0) {
    await sleep(waitMs);
  }
};

const setFatalError = (error: unknown): void => {
  if (fatalError !== null) {
    return;
  }

  fatalError = error;
};

const stopActiveMarketSession = async (): Promise<void> => {
  if (!activeMarketSession) {
    return;
  }

  const sessionToStop = activeMarketSession;
  activeMarketSession = null;
  await sessionToStop.stop();
};

const prepareSnapshotsForSlug = async (targetMarketSlug: string): Promise<void> => {
  if (activeSnapshotMarketSlug === targetMarketSlug) {
    return;
  }

  const latestSnapshot = await getLatestSnapshotState();
  if (latestSnapshot?.marketSlug === targetMarketSlug) {
    console.log(`[ORDERBOOK] Reusing snapshots for ${targetMarketSlug} after restart`);
  } else {
    await clearSnapshots();
    console.log(`[ORDERBOOK] Prepared snapshot table for ${targetMarketSlug}`);
  }

  activeSnapshotMarketSlug = targetMarketSlug;
};

const ensureMarketSession = async (targetMarketSlug: string): Promise<LiveMarketOrderbookSession | null> => {
  if (activeMarketSession?.market.slug === targetMarketSlug) {
    return activeMarketSession;
  }

  await stopActiveMarketSession();

  await prepareSnapshotsForSlug(targetMarketSlug);

  const market = cachedMarket ?? await fetchCurrentMarket(targetMarketSlug);
  if (!market) {
    return null;
  }

  cachedMarket = market;
  activeMarketSession = new LiveMarketOrderbookSession(market, setFatalError);
  console.log(`[ORDERBOOK] Started WebSocket session for ${market.slug}`);
  return activeMarketSession;
};

// Attempts to improve the previous second's snapshot with any late-arriving events.
// Called at the start of each cycle, before the session might change.
const tryUpdatePreviousSnapshot = async (): Promise<void> => {
  if (!pendingUpdate) return;

  const pending = pendingUpdate;
  pendingUpdate = null;

  if (!activeMarketSession || activeMarketSession.market.slug !== pending.marketSlug) {
    // Session already changed — can't rebuild, just release buffer memory if possible.
    activeMarketSession?.commitThrough(pending.targetSecondMs);
    return;
  }

  // Cheap O(N) scan — skip the expensive rebuild if no late events arrived.
  const latestTs = activeMarketSession.getLastWsEventTimestampAt(pending.targetSecondMs);
  if (latestTs <= pending.lastWsEventTimestampMs) {
    activeMarketSession.commitThrough(pending.targetSecondMs);
    return;
  }

  const { values, lastWsEventTimestampMs } = activeMarketSession.getCurrentSnapshotAt(pending.targetSecondMs);
  activeMarketSession.commitThrough(pending.targetSecondMs);

  if (!values || lastWsEventTimestampMs <= pending.lastWsEventTimestampMs) {
    return;
  }

  await updateModelSnapshot({
    marketSlug: pending.marketSlug,
    targetSecondMs: pending.targetSecondMs,
    sampledAtMs: Date.now(),
    lastWsEventTimestampMs,
    values,
  });

  const improved = lastWsEventTimestampMs - pending.lastWsEventTimestampMs;
  console.log(
    `[ORDERBOOK] Overwrite snapshot ${new Date(pending.targetSecondMs).toISOString().slice(11, 19)}: last_ws_event improved by +${improved}ms`,
  );
};

const sampleCurrentOrderbook = async (
  session: LiveMarketOrderbookSession,
  targetSecondMs: number,
  sampledAtMs: number,
): Promise<void> => {
  const { values, lastWsEventTimestampMs } = session.getCurrentSnapshotAt(targetSecondMs);
  if (!values) {
    console.warn(`[ORDERBOOK] No full orderbook state ready for ${session.market.slug} at ${targetSecondMs}`);
    return;
  }

  await saveModelSnapshot({
    market: session.market,
    marketStartMs: session.marketStartMs,
    targetSecondMs,
    sampledAtMs,
    lastWsEventTimestampMs,
    values,
  });

  pendingUpdate = {
    marketSlug: session.market.slug,
    targetSecondMs,
    lastWsEventTimestampMs,
  };
};

const listener = async () => {
  try {
    console.log("START ORDERBOOK-POLLER");

    await checkAndCreateTables();

    const httpPort = Number.parseInt(process.env.ORDERBOOK_HTTP_PORT ?? "5001", 10);
    httpServer = startHttpServer(() => activeMarketSession, httpPort);
    console.log(`[ORDERBOOK-HTTP] listening on 127.0.0.1:${httpPort}`);

    const startupMarketSlug = getCurrentMarketSlug(Date.now());
    await prepareSnapshotsForSlug(startupMarketSlug);
    cachedMarket = await fetchCurrentMarket(startupMarketSlug);

    while (true) {
      const targetSecondMs = getNextSecondBoundaryMs(Date.now());
      // Wait SNAPSHOT_DELAY_MS past the boundary so WS events for the last ~7ms of the second arrive.
      await sleepUntil(targetSecondMs + SNAPSHOT_DELAY_MS);
      // Capture sample time immediately after waking — before any buffer scanning or
      // session work that would add spurious milliseconds to fetch_started_at_ms.
      const sampledAtMs = Date.now();

      if (fatalError !== null) {
        throw fatalError;
      }

      // Rebuild previous snapshot with any late-arriving events.
      // commitThrough runs synchronously (before the first await inside), so the buffer
      // is pruned immediately. The DB UPDATE runs in the background — it must not block
      // the current cycle's snapshot which has a 100ms deadline.
      void tryUpdatePreviousSnapshot().catch((error) => {
        console.error("[ORDERBOOK] Failed to overwrite snapshot:", error);
      });

      const targetMarketSlug = getCurrentMarketSlug(targetSecondMs);
      if (cachedMarket?.slug !== targetMarketSlug) {
        cachedMarket = null;
      }

      const session = await ensureMarketSession(targetMarketSlug);
      if (!session) {
        console.warn(`[ORDERBOOK] Active market ${targetMarketSlug} not found yet`);
        continue;
      }

      try {
        await sampleCurrentOrderbook(session, targetSecondMs, sampledAtMs);
      } catch (error) {
        if (error instanceof LateSnapshotWriteError) {
          console.warn(
            `[ORDERBOOK] Skipping late snapshot for ${targetMarketSlug}: target=${error.targetSecondMs} saved=${error.savedAtMs} lateness=${error.latenessMs}ms`,
          );
          continue;
        }

        throw error;
      }
    }
  } catch (error) {
    console.error("orderbook-poller error", error);
    httpServer?.stop();
    await stopActiveMarketSession();
    stopScript();
  }
};

await listener();
