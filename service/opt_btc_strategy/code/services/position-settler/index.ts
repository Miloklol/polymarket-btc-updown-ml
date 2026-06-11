import { stopScript } from "../shared/utils/stopScript.js";
import { sleep } from "../shared/utils/sleep.js";
import sqlClient from "../shared/helpers/sqlClient.js";
import { settlePosition } from "./settlePosition.js";

const SETTLE_INTERVAL_MS = 15_000; // check every 15 seconds

const fetchOpenPositions = async () => {
  return sqlClient.unsafe(
    `SELECT id, market_slug, token_id, outcome, side, price, size, amount, polymarket_order_id, created_at, filled_at
     FROM market_positions
     WHERE status = 'filled'
     ORDER BY created_at ASC`,
  );
};

const ensureTables = async () => {
  await sqlClient.unsafe(`
    CREATE TABLE IF NOT EXISTS market_outcomes (
      id               SERIAL PRIMARY KEY,
      market_slug      VARCHAR(100) NOT NULL UNIQUE,
      market_start_ms  BIGINT NOT NULL,
      outcome          SMALLINT,
      final_up_price   NUMERIC(6,4),
      final_down_price NUMERIC(6,4),
      recorded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS market_outcomes_start_ms_idx ON market_outcomes (market_start_ms);
  `);
};

const listener = async () => {
  try {
    console.log("START POSITION-SETTLER");
    await ensureTables();

    while (true) {
      const positions = await fetchOpenPositions();

      console.log(`[SETTLER] Found ${positions.length} filled position(s)`);

      for (const pos of positions) {
        console.log(`[SETTLER] Processing #${pos.id} ${pos.market_slug} outcome=${pos.outcome} amount=$${Number(pos.amount).toFixed(2)}`);
        try {
          await settlePosition(pos);
        } catch (err) {
          console.error(`[SETTLER] Error settling position #${pos.id}:`, err);
        }
      }

      await sleep(SETTLE_INTERVAL_MS);
    }
  } catch (error) {
    console.error("position-settler error", error);
    stopScript();
  }
};

listener();
