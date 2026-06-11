import sqlClient from "../shared/helpers/sqlClient.js";

export const checkAndCreateTables = async (): Promise<void> => {
  await sqlClient.begin(async (sql) => {
    await sql.unsafe(`
    CREATE TABLE IF NOT EXISTS market_positions (
        id BIGSERIAL PRIMARY KEY,
        market_slug VARCHAR(100) NOT NULL,
        token_id VARCHAR(200) NOT NULL,
        outcome VARCHAR(10) NOT NULL,
        side VARCHAR(4) NOT NULL,
        price NUMERIC(6,4) NOT NULL,
        size NUMERIC(14,4) NOT NULL,
        amount NUMERIC(14,4) NOT NULL,
        status VARCHAR(20) NOT NULL DEFAULT 'pending',
        polymarket_order_id VARCHAR(200),
        created_at BIGINT NOT NULL,
        filled_at BIGINT,
        settled_at BIGINT,
        pnl NUMERIC(14,4),
        payout NUMERIC(14,4),
        winning_outcome VARCHAR(10)
    );

    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS prediction_id BIGINT;
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS requested_buy_amount NUMERIC(14,4);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS actual_cash_spent NUMERIC(14,4);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS actual_size_matched NUMERIC(14,4);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS avg_fill_price NUMERIC(14,6);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS fees_paid NUMERIC(14,6);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS failure_reason VARCHAR(120);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS submit_status VARCHAR(32);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS submit_making_amount NUMERIC(18,6);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS submit_taking_amount NUMERIC(18,6);
    ALTER TABLE market_positions ADD COLUMN IF NOT EXISTS submit_response_at BIGINT;

    CREATE INDEX IF NOT EXISTS market_positions_slug_status_idx
    ON market_positions (market_slug, status);

    CREATE INDEX IF NOT EXISTS market_positions_status_idx
    ON market_positions (status);

    CREATE UNIQUE INDEX IF NOT EXISTS market_positions_prediction_id_unique_idx
    ON market_positions (prediction_id)
    WHERE prediction_id IS NOT NULL;

    CREATE TABLE IF NOT EXISTS market_allocation (
        market_slug VARCHAR(100) PRIMARY KEY,
        allocated_amount NUMERIC(14,4) NOT NULL DEFAULT 0,
        pending_amount NUMERIC(14,4) NOT NULL DEFAULT 0,
        updated_at BIGINT NOT NULL
    );

    ALTER TABLE market_allocation
      ADD COLUMN IF NOT EXISTS direction VARCHAR(10);

    CREATE TABLE IF NOT EXISTS predictions (
        id SERIAL PRIMARY KEY,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        market_slug VARCHAR(100) NOT NULL,
        prob_up NUMERIC(8,6) NOT NULL DEFAULT 0,
        rows_predicted INTEGER NOT NULL DEFAULT 0,
        up_bid NUMERIC(6,4) NOT NULL DEFAULT 0,
        up_ask NUMERIC(6,4) NOT NULL DEFAULT 0,
        down_bid NUMERIC(6,4) NOT NULL DEFAULT 0,
        down_ask NUMERIC(6,4) NOT NULL DEFAULT 0,
        should_trade BOOLEAN NOT NULL DEFAULT FALSE,
        trade_dir VARCHAR(4),
        trade_price NUMERIC(6,4),
        kelly_fraction NUMERIC(10,6),
        free_capital NUMERIC(14,4),
        distributed NUMERIC(14,4),
        total_bankroll NUMERIC(14,4),
        target_dollars NUMERIC(14,4),
        buy_amount NUMERIC(14,4) NOT NULL DEFAULT 0
    );

    ALTER TABLE predictions
      ADD COLUMN IF NOT EXISTS consumed_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS attempted_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS execution_status VARCHAR(32);
    ALTER TABLE predictions ADD COLUMN IF NOT EXISTS balance_updated_at BIGINT;
    ALTER TABLE predictions ADD COLUMN IF NOT EXISTS balance_is_stale BOOLEAN;

    CREATE INDEX IF NOT EXISTS predictions_queued_market_created_idx
    ON predictions (market_slug, created_at, id)
    WHERE execution_status = 'queued';

    UPDATE predictions
    SET execution_status = 'queued'
    WHERE should_trade = TRUE
      AND execution_status IS NULL;

    UPDATE market_positions
    SET requested_buy_amount = COALESCE(requested_buy_amount, amount),
        actual_cash_spent = COALESCE(actual_cash_spent, CASE WHEN status IN ('filled', 'won', 'lost') THEN amount ELSE 0 END),
        actual_size_matched = COALESCE(actual_size_matched, CASE WHEN status IN ('filled', 'won', 'lost') THEN size ELSE 0 END),
        amount = COALESCE(actual_cash_spent, CASE WHEN status IN ('filled', 'won', 'lost') THEN amount ELSE 0 END)
    WHERE requested_buy_amount IS NULL
       OR actual_cash_spent IS NULL
       OR actual_size_matched IS NULL;
    `);
  });

  console.log("market_positions + market_allocation tables created/verified");
};
