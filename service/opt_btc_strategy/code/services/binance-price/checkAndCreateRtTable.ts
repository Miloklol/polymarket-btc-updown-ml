import sqlClient from "../shared/helpers/sqlClient.js";

export const checkAndCreateRtTable = async (): Promise<void> => {
  await sqlClient.begin(async (sql) => {
    await sql.unsafe(`
    CREATE TABLE IF NOT EXISTS binance_kline_rt (
        id              BIGSERIAL PRIMARY KEY,
        open_time       BIGINT        NOT NULL,
        open_price      NUMERIC       NOT NULL,
        high_price      NUMERIC       NOT NULL,
        low_price       NUMERIC       NOT NULL,
        close_price     NUMERIC       NOT NULL,
        volume          NUMERIC       NOT NULL,
        quote_volume    NUMERIC       NOT NULL,
        trades          INTEGER       NOT NULL,
        taker_buy_base  NUMERIC       NOT NULL DEFAULT 0,
        taker_buy_quote NUMERIC       NOT NULL DEFAULT 0,
        saved_at_ms     BIGINT        NOT NULL
    );
    CREATE UNIQUE INDEX IF NOT EXISTS binance_kline_rt_open_time_uniq
        ON binance_kline_rt (open_time);
    CREATE INDEX IF NOT EXISTS binance_kline_rt_open_time_desc_idx
        ON binance_kline_rt (open_time DESC);
    `);
  });
  console.log("binance_kline_rt table and indexes created/verified");
};
