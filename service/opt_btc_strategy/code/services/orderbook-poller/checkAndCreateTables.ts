import sqlClient from "../shared/helpers/sqlClient.js";
import { ORDERBOOK_CAPTURE_DEADLINE_MS } from "../shared/constants/intervals.js";

const buildOrderbookColumnDefinitions = (type: "NUMERIC"): string[] => {
  const columns: string[] = [];

  for (let i = 0; i < 10; i++) {
    for (const outcome of ["up", "down"]) {
      for (const side of ["asks", "bids"]) {
        columns.push(`${side}_${i}_price_${outcome} ${type} NOT NULL DEFAULT 0`);
        columns.push(`${side}_${i}_amount_${outcome} ${type} NOT NULL DEFAULT 0`);
      }
    }
  }

  return columns;
};

export const ORDERBOOK_NUMERIC_COLUMNS = buildOrderbookColumnDefinitions("NUMERIC");
export const ORDERBOOK_HISTORY_COLUMNS = ORDERBOOK_NUMERIC_COLUMNS;

export const OB_COLUMN_NAMES: string[] = [];
for (let i = 0; i < 10; i++) {
  for (const outcome of ["up", "down"]) {
    for (const side of ["asks", "bids"]) {
      OB_COLUMN_NAMES.push(`${side}_${i}_price_${outcome}`);
      OB_COLUMN_NAMES.push(`${side}_${i}_amount_${outcome}`);
    }
  }
}

const HISTORY_NUMERIC_CASTS = OB_COLUMN_NAMES.map(
  (columnName) =>
    `ALTER TABLE live_orderbook_history ALTER COLUMN ${columnName} TYPE NUMERIC USING ${columnName}::NUMERIC`,
);

export const checkAndCreateTables = async (): Promise<void> => {
  await sqlClient.begin(async (sql) => {
    await sql.unsafe(`
    CREATE TABLE IF NOT EXISTS orderbook_snapshots (
        id BIGSERIAL PRIMARY KEY,
        market_slug TEXT NOT NULL,
        market_start_ms BIGINT NOT NULL,
        ts_ms BIGINT NOT NULL,
        target_second_ms BIGINT NOT NULL DEFAULT 0,
        fetch_started_at_ms BIGINT NOT NULL DEFAULT 0,
        fetch_completed_at_ms BIGINT NOT NULL DEFAULT 0,
        saved_at_ms BIGINT NOT NULL DEFAULT 0,
        lateness_ms INTEGER NOT NULL DEFAULT 0 CHECK (lateness_ms >= 0 AND lateness_ms < ${ORDERBOOK_CAPTURE_DEADLINE_MS}),
        token_id_up TEXT NOT NULL DEFAULT '',
        token_id_down TEXT NOT NULL DEFAULT '',
        ${ORDERBOOK_NUMERIC_COLUMNS.join(",\n        ")}
    );

    CREATE INDEX IF NOT EXISTS obs_market_slug_idx
    ON orderbook_snapshots (market_slug);

    CREATE INDEX IF NOT EXISTS obs_ts_ms_idx
    ON orderbook_snapshots (ts_ms);

    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS token_id_up TEXT NOT NULL DEFAULT '';
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS token_id_down TEXT NOT NULL DEFAULT '';
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS target_second_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS fetch_started_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS fetch_completed_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS saved_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS lateness_ms INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE orderbook_snapshots DROP CONSTRAINT IF EXISTS orderbook_snapshots_lateness_ms_check;
    ALTER TABLE orderbook_snapshots
      ADD CONSTRAINT orderbook_snapshots_lateness_ms_check
      CHECK (lateness_ms >= 0 AND lateness_ms < ${ORDERBOOK_CAPTURE_DEADLINE_MS});
    ALTER TABLE orderbook_snapshots ADD COLUMN IF NOT EXISTS last_ws_event_timestamp_ms BIGINT NOT NULL DEFAULT 0;

    CREATE TABLE IF NOT EXISTS live_orderbook_history (
        id BIGSERIAL PRIMARY KEY,
        market_slug TEXT NOT NULL,
        market_start_ms BIGINT NOT NULL,
        ts_ms BIGINT NOT NULL,
        target_second_ms BIGINT NOT NULL DEFAULT 0,
        fetch_started_at_ms BIGINT NOT NULL DEFAULT 0,
        fetch_completed_at_ms BIGINT NOT NULL DEFAULT 0,
        saved_at_ms BIGINT NOT NULL DEFAULT 0,
        lateness_ms INTEGER NOT NULL DEFAULT 0 CHECK (lateness_ms >= 0 AND lateness_ms < ${ORDERBOOK_CAPTURE_DEADLINE_MS}),
        token_id_up TEXT NOT NULL DEFAULT '',
        token_id_down TEXT NOT NULL DEFAULT '',
        ${ORDERBOOK_HISTORY_COLUMNS.join(",\n        ")}
    );

    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS token_id_up TEXT NOT NULL DEFAULT '';
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS token_id_down TEXT NOT NULL DEFAULT '';
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS target_second_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS fetch_started_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS fetch_completed_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS saved_at_ms BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS lateness_ms INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE live_orderbook_history ALTER COLUMN token_id_up SET DEFAULT '';
    ALTER TABLE live_orderbook_history ALTER COLUMN token_id_down SET DEFAULT '';
    ALTER TABLE live_orderbook_history ALTER COLUMN target_second_ms SET DEFAULT 0;
    ALTER TABLE live_orderbook_history ALTER COLUMN fetch_started_at_ms SET DEFAULT 0;
    ALTER TABLE live_orderbook_history ALTER COLUMN fetch_completed_at_ms SET DEFAULT 0;
    ALTER TABLE live_orderbook_history ALTER COLUMN saved_at_ms SET DEFAULT 0;
    ALTER TABLE live_orderbook_history ALTER COLUMN lateness_ms SET DEFAULT 0;
    ALTER TABLE live_orderbook_history DROP CONSTRAINT IF EXISTS live_orderbook_history_lateness_ms_check;
    ALTER TABLE live_orderbook_history
      ADD CONSTRAINT live_orderbook_history_lateness_ms_check
      CHECK (lateness_ms >= 0 AND lateness_ms < ${ORDERBOOK_CAPTURE_DEADLINE_MS});
    ALTER TABLE live_orderbook_history ADD COLUMN IF NOT EXISTS last_ws_event_timestamp_ms BIGINT NOT NULL DEFAULT 0;

    ${HISTORY_NUMERIC_CASTS.join(";\n    ")};
    DROP INDEX IF EXISTS live_orderbook_history_source_event_id_idx;
    DROP INDEX IF EXISTS live_orderbook_history_market_slug_ts_ms_idx;
    DROP INDEX IF EXISTS live_orderbook_history_market_slug_target_second_ms_idx;
    ALTER TABLE live_orderbook_history DROP COLUMN IF EXISTS source_event_id;
    ALTER TABLE live_orderbook_history DROP COLUMN IF EXISTS source_event_type;
    ALTER TABLE live_orderbook_history DROP COLUMN IF EXISTS source_event_timestamp_ms;
    ALTER TABLE live_orderbook_history DROP COLUMN IF EXISTS received_at_ms;

    CREATE INDEX IF NOT EXISTS live_oh_market_slug_idx
    ON live_orderbook_history (market_slug);

    CREATE INDEX IF NOT EXISTS live_oh_ts_ms_idx
    ON live_orderbook_history (ts_ms);
    `);
  });

  console.log("orderbook_snapshots and live_orderbook_history tables created/verified");
};
