import sqlClient from "../shared/helpers/sqlClient.js";

export type PredictionExecutionStatus =
  | "queued"
  | "claimed"
  | "live"
  | "filled"
  | "failed"
  | "submit_unknown"
  | "stale";

const updatePrediction = async (
  predictionId: number,
  status: PredictionExecutionStatus,
  setAttemptedAt: boolean,
): Promise<void> => {
  await sqlClient.unsafe(
    `
      UPDATE predictions
      SET execution_status = $2,
          attempted_at = CASE WHEN $3 THEN COALESCE(attempted_at, NOW()) ELSE attempted_at END
      WHERE id = $1
    `,
    [predictionId, status, setAttemptedAt],
  );
};

const staleQueuedPredictionsForMarketWithSql = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
): Promise<number> => {
  const rows = await sql.unsafe(
    `
      UPDATE predictions
      SET execution_status = 'stale'
      WHERE market_slug = $1
        AND should_trade = TRUE
        AND execution_status = 'queued'
      RETURNING id
    `,
    [marketSlug],
  );

  return rows.length;
};

export const markPredictionAttempted = async (
  predictionId: number,
): Promise<void> => {
  await updatePrediction(predictionId, "claimed", true);
};

export const markPredictionLive = async (
  predictionId: number,
): Promise<void> => {
  await updatePrediction(predictionId, "live", true);
};

export const markPredictionFilled = async (
  predictionId: number,
): Promise<void> => {
  await updatePrediction(predictionId, "filled", true);
};

export const markPredictionFailed = async (
  predictionId: number,
): Promise<void> => {
  await updatePrediction(predictionId, "failed", false);
};

export const markPredictionSubmitUnknown = async (
  predictionId: number,
): Promise<void> => {
  await updatePrediction(predictionId, "submit_unknown", false);
};

export const staleQueuedPredictionsForMarket = async (
  marketSlug: string,
): Promise<number> =>
  staleQueuedPredictionsForMarketWithSql(sqlClient, marketSlug);

export const staleQueuedPredictionsForMarketInTransaction =
  staleQueuedPredictionsForMarketWithSql;
