import { sortAndPadLevels } from "../shared/orderbook/sortAndPadLevels.js";
import type { LiveMarketOrderbookSession } from "./liveMarketOrderbookSession.js";

const TOP_DEPTH = 2;

const formatLevels = (
  levels: { price: string; size: string }[],
  ascending: boolean,
): { price: number; size: number }[] =>
  sortAndPadLevels(levels, ascending, TOP_DEPTH).map((l) => ({
    price: l.price,
    size: l.amount,
  }));

export interface IHttpServer {
  stop: () => void;
}

export const startHttpServer = (
  getActiveSession: () => LiveMarketOrderbookSession | null,
  port: number,
): IHttpServer => {
  const server = Bun.serve({
    port,
    hostname: "127.0.0.1",
    fetch(req) {
      const url = new URL(req.url);

      if (url.pathname === "/health") {
        const session = getActiveSession();
        return Response.json({
          ok: true,
          hasSession: session !== null,
          sessionReady: session?.isReady() ?? false,
          marketSlug: session?.market.slug ?? null,
        });
      }

      const match = url.pathname.match(/^\/current-ob\/(.+)$/);
      if (match) {
        const requestedSlug = decodeURIComponent(match[1]!);
        const session = getActiveSession();

        if (session === null) {
          return Response.json(
            { error: "no_session", activeSlug: null },
            { status: 503 },
          );
        }

        if (session.market.slug !== requestedSlug) {
          return Response.json(
            { error: "market_mismatch", activeSlug: session.market.slug },
            { status: 409 },
          );
        }

        if (!session.isReady()) {
          return Response.json({ error: "not_ready" }, { status: 503 });
        }

        const nowMs = Date.now();
        const { books, lastWsEventTimestampMs } = session.getCurrentBooksAt(nowMs);

        if (books === null) {
          return Response.json({ error: "no_books" }, { status: 503 });
        }

        return Response.json({
          market_slug: requestedSlug,
          server_ts_ms: nowMs,
          last_ws_event_ts_ms: lastWsEventTimestampMs,
          ws_age_ms: lastWsEventTimestampMs > 0 ? nowMs - lastWsEventTimestampMs : null,
          up: {
            asks: formatLevels(books.up.asks, true),
            bids: formatLevels(books.up.bids, false),
          },
          down: {
            asks: formatLevels(books.down.asks, true),
            bids: formatLevels(books.down.bids, false),
          },
        });
      }

      return new Response("Not Found", { status: 404 });
    },
  });

  return {
    stop: () => {
      server.stop();
    },
  };
};
