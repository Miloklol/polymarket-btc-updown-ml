import sqlClient from "../shared/helpers/sqlClient.js";

interface IPruneOldKlinesParams {
  retentionMs: number;
}

export const pruneOldKlines = async ({
  retentionMs,
}: IPruneOldKlinesParams): Promise<number> => {
  const threshold = Date.now() - retentionMs;
  const result = await sqlClient.unsafe(
    `DELETE FROM binance_kline WHERE open_time < $1`,
    [threshold],
  );
  return result.count;
};
