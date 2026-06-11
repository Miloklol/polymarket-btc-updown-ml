import sqlClient from "../shared/helpers/sqlClient.js";

export const saveBalance = async (
  balance: string,
  sourceRpcUrl: string,
): Promise<void> => {
  await sqlClient.unsafe(
    `
      INSERT INTO account_balance (id, free_capital, updated_at, source_rpc_url)
      VALUES (1, $1, $2, $3)
      ON CONFLICT (id) DO UPDATE
      SET free_capital = EXCLUDED.free_capital,
          updated_at = EXCLUDED.updated_at,
          source_rpc_url = EXCLUDED.source_rpc_url
    `,
    [balance, Date.now(), sourceRpcUrl],
  );
};
