import { ORDERBOOK_CAPTURE_DEADLINE_MS } from "../shared/constants/intervals.js";
import sqlClient from "../shared/helpers/sqlClient.js";
import { OB_COLUMN_NAMES } from "./checkAndCreateTables.js";
import type { ICurrentMarket } from "./fetchCurrentMarket.js";

interface ISaveModelSnapshotParams {
  market: ICurrentMarket;
  marketStartMs: number;
  targetSecondMs: number;
  sampledAtMs: number;
  lastWsEventTimestampMs: number;
  values: number[];
}

export interface ILatestSnapshotState {
  marketSlug: string;
  targetSecondMs: number;
}

export class LateSnapshotWriteError extends Error {
  readonly targetSecondMs: number;
  readonly savedAtMs: number;
  readonly latenessMs: number;

  constructor(targetSecondMs: number, savedAtMs: number, latenessMs: number) {
    super(`Late orderbook snapshot skipped: target=${targetSecondMs} saved=${savedAtMs} lateness=${latenessMs}`);
    this.name = "LateSnapshotWriteError";
    this.targetSecondMs = targetSecondMs;
    this.savedAtMs = savedAtMs;
    this.latenessMs = latenessMs;
  }
}

const buildUpdateSQL = (tableName: "orderbook_snapshots" | "live_orderbook_history"): string => {
  const setClauses = [
    "ts_ms = $1",
    "last_ws_event_timestamp_ms = $2",
    ...OB_COLUMN_NAMES.map((col, idx) => `${col} = $${idx + 3}`),
  ].join(", ");
  const marketSlugParam = `$${OB_COLUMN_NAMES.length + 3}`;
  const targetSecondParam = `$${OB_COLUMN_NAMES.length + 4}`;
  return `UPDATE ${tableName} SET ${setClauses} WHERE market_slug = ${marketSlugParam} AND target_second_ms = ${targetSecondParam}`;
};

const orderbookUpdateSQL = buildUpdateSQL("orderbook_snapshots");
const historyUpdateSQL = buildUpdateSQL("live_orderbook_history");

const buildInsertSQL = (tableName: "orderbook_snapshots" | "live_orderbook_history"): string => {
  const placeholders = OB_COLUMN_NAMES.map((_, idx) => `$${idx + 12}`).join(", ");
  return `INSERT INTO ${tableName} (
       market_slug,
       market_start_ms,
       ts_ms,
       target_second_ms,
       fetch_started_at_ms,
       fetch_completed_at_ms,
       saved_at_ms,
       lateness_ms,
       last_ws_event_timestamp_ms,
       token_id_up,
       token_id_down,
       ${OB_COLUMN_NAMES.join(", ")}
     )
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, ${placeholders})
     RETURNING id`;
};

const orderbookInsertSQL = buildInsertSQL("orderbook_snapshots");
const historyInsertSQL = buildInsertSQL("live_orderbook_history");

const getTokenIds = (market: ICurrentMarket) => ({
  up: market.tokens.find((token) => token.outcome === "up")?.tokenId ?? "",
  down: market.tokens.find((token) => token.outcome === "down")?.tokenId ?? "",
});

export const saveModelSnapshot = async ({
  market,
  marketStartMs,
  targetSecondMs,
  sampledAtMs,
  lastWsEventTimestampMs,
  values,
}: ISaveModelSnapshotParams): Promise<void> => {
  const tokens = getTokenIds(market);
  const savedAtMs = Date.now();
  const latenessMs = savedAtMs - targetSecondMs;

  if (latenessMs >= ORDERBOOK_CAPTURE_DEADLINE_MS) {
    throw new LateSnapshotWriteError(targetSecondMs, savedAtMs, latenessMs);
  }

  const insertParams = [
    market.slug,
    marketStartMs,
    targetSecondMs,
    targetSecondMs,
    sampledAtMs,
    sampledAtMs,
    savedAtMs,
    latenessMs,
    lastWsEventTimestampMs,
    tokens.up,
    tokens.down,
    ...values,
  ];

  await sqlClient.begin(async (sql) => {
    const orderbookRows = await sql.unsafe(orderbookInsertSQL, insertParams) as { id: number }[];
    if (!orderbookRows[0]?.id) {
      throw new Error("Failed to insert orderbook snapshot");
    }

    const historyRows = await sql.unsafe(historyInsertSQL, insertParams) as { id: number }[];
    if (!historyRows[0]?.id) {
      throw new Error("Failed to insert live orderbook history snapshot");
    }
  });
};

interface IUpdateModelSnapshotParams {
  marketSlug: string;
  targetSecondMs: number;
  sampledAtMs: number;
  lastWsEventTimestampMs: number;
  values: number[];
}

export const updateModelSnapshot = async ({
  marketSlug,
  targetSecondMs,
  sampledAtMs,
  lastWsEventTimestampMs,
  values,
}: IUpdateModelSnapshotParams): Promise<void> => {
  const updateParams = [targetSecondMs, lastWsEventTimestampMs, ...values, marketSlug, targetSecondMs];

  await sqlClient.begin(async (sql) => {
    await sql.unsafe(orderbookUpdateSQL, updateParams);
    await sql.unsafe(historyUpdateSQL, updateParams);
  });
};

export const clearSnapshots = async (): Promise<void> => {
  await sqlClient.unsafe(`TRUNCATE orderbook_snapshots`);
};

export const getLatestSnapshotState = async (): Promise<ILatestSnapshotState | null> => {
  const rows = await sqlClient.unsafe(
    `SELECT market_slug, target_second_ms
       FROM orderbook_snapshots
      ORDER BY target_second_ms DESC, ts_ms DESC
      LIMIT 1`,
  ) as { market_slug: string; target_second_ms: number }[];

  if (rows.length === 0) {
    return null;
  }

  return {
    marketSlug: rows[0]!.market_slug,
    targetSecondMs: Number(rows[0]!.target_second_ms),
  };
};
