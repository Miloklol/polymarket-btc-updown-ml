import sqlClient from "../shared/helpers/sqlClient.js";

export const checkAndCreateTables = async (): Promise<void> => {
  await sqlClient.begin(async (sql) => {
    await sql.unsafe(`
    CREATE TABLE IF NOT EXISTS account_balance (
        id BIGSERIAL PRIMARY KEY,
        free_capital NUMERIC NOT NULL,
        updated_at BIGINT NOT NULL
    );

    ALTER TABLE account_balance
      ADD COLUMN IF NOT EXISTS source_rpc_url VARCHAR(255);
    `);
  });

  console.log("account_balance table created/verified");
};
