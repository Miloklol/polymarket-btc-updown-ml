import sqlClient from "../shared/helpers/sqlClient.js";

export interface IClaimedPrediction {
  id: number;
  market_slug: string;
  should_trade: boolean;
  trade_dir: string | null;
  trade_price: number | null;
  buy_amount: number;
  age_ms: number;
}

// Свежесть claim'а: берём только predictions созданные за последние FRESH_WINDOW_MS.
// Predictions старше — считаются устаревшими (цена двинулась) и игнорируются.
// 500ms = захватывает текущую секунду + chassis (predict_live tick = 1s).
const FRESH_WINDOW_MS = 500;

export const claimPrediction = async (
  marketSlug: string,
): Promise<IClaimedPrediction | null> => {
  // ORDER BY created_at DESC — берём САМОЕ СВЕЖЕЕ. У него актуальные цены.
  // Если в очереди старые — они должны быть expire'нуты cold-path таймером.
  // Доп. защита: freshness фильтр прямо в claim'е.
  const rows = await sqlClient.unsafe(
    `
      WITH next_prediction AS (
        SELECT id, EXTRACT(EPOCH FROM (NOW() - created_at)) * 1000 AS age_ms
        FROM predictions
        WHERE market_slug = $1
          AND should_trade = TRUE
          AND execution_status = 'queued'
          AND created_at > NOW() - ($2::text || ' milliseconds')::interval
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      )
      UPDATE predictions AS p
      SET consumed_at = NOW(),
          execution_status = 'claimed'
      FROM next_prediction
      WHERE p.id = next_prediction.id
      RETURNING p.id, p.market_slug, p.should_trade, p.trade_dir,
                p.trade_price, p.buy_amount, next_prediction.age_ms
    `,
    [marketSlug, String(FRESH_WINDOW_MS)],
  );

  if (rows.length === 0) return null;

  const row = rows[0];
  return {
    id: Number(row.id),
    market_slug: row.market_slug,
    should_trade: Boolean(row.should_trade),
    trade_dir: row.trade_dir,
    trade_price: row.trade_price !== null ? Number(row.trade_price) : null,
    buy_amount: Number(row.buy_amount),
    age_ms: Math.round(Number(row.age_ms)),
  };
};

// Устаревшие predictions:
//   - для других маркетов (как раньше)
//   - для текущего маркета старше FRESH_WINDOW_MS
//   Cold-path таймер вызывает периодически.
export const expireStalePredictions = async (
  currentMarketSlug: string,
): Promise<number> => {
  const rows = await sqlClient.unsafe(
    `
      UPDATE predictions
      SET execution_status = 'stale'
      WHERE should_trade = TRUE
        AND execution_status = 'queued'
        AND (
          market_slug <> $1
          OR created_at <= NOW() - ($2::text || ' milliseconds')::interval
        )
      RETURNING id
    `,
    [currentMarketSlug, String(FRESH_WINDOW_MS)],
  );

  return rows.length;
};
