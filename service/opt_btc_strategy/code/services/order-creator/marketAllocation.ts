import sqlClient from "../shared/helpers/sqlClient.js";

const reserveAllocationWithSql = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
  now: number,
): Promise<void> => {
  await sql.unsafe(
    `INSERT INTO market_allocation (market_slug, allocated_amount, pending_amount, direction, updated_at)
     VALUES ($1, $2, $2, NULL, $3)
     ON CONFLICT (market_slug) DO UPDATE
       SET allocated_amount = market_allocation.allocated_amount + $2,
           pending_amount = market_allocation.pending_amount + $2,
           updated_at = $3`,
    [marketSlug, reservedAmount, now],
  );
};

const confirmAllocationWithSql = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
  actualAmount: number,
  now: number,
): Promise<void> => {
  await sql.unsafe(
    `UPDATE market_allocation
     SET allocated_amount = GREATEST(allocated_amount - $2 + $3, 0),
         pending_amount = GREATEST(pending_amount - $2, 0),
         updated_at = $4
     WHERE market_slug = $1`,
    [marketSlug, reservedAmount, actualAmount, now],
  );
};

const releaseAllocationWithSql = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
  now: number,
): Promise<void> => {
  await sql.unsafe(
    `UPDATE market_allocation
     SET allocated_amount = GREATEST(allocated_amount - $2, 0),
         pending_amount = GREATEST(pending_amount - $2, 0),
         updated_at = $3
     WHERE market_slug = $1`,
    [marketSlug, reservedAmount, now],
  );
};

export const reserveAllocation = async (
  marketSlug: string,
  reservedAmount: number,
): Promise<void> => {
  const now = Date.now();
  await reserveAllocationWithSql(sqlClient, marketSlug, reservedAmount, now);

  console.log(
    `[ALLOCATION] Reserved $${reservedAmount.toFixed(2)} for ${marketSlug}`,
  );
};

export const confirmAllocation = async (
  marketSlug: string,
  reservedAmount: number,
  actualAmount: number,
): Promise<void> => {
  const now = Date.now();
  await confirmAllocationWithSql(
    sqlClient,
    marketSlug,
    reservedAmount,
    actualAmount,
    now,
  );

  console.log(
    `[ALLOCATION] Confirmed reserved=$${reservedAmount.toFixed(2)} actual=$${actualAmount.toFixed(2)} for ${marketSlug}`,
  );
};

export const releaseAllocation = async (
  marketSlug: string,
  reservedAmount: number,
): Promise<void> => {
  const now = Date.now();
  await releaseAllocationWithSql(sqlClient, marketSlug, reservedAmount, now);

  console.log(
    `[ALLOCATION] Released $${reservedAmount.toFixed(2)} for ${marketSlug}`,
  );
};

export const reserveAllocationInTransaction = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
): Promise<void> => {
  await reserveAllocationWithSql(sql, marketSlug, reservedAmount, Date.now());
};

export const confirmAllocationInTransaction = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
  actualAmount: number,
): Promise<void> => {
  await confirmAllocationWithSql(
    sql,
    marketSlug,
    reservedAmount,
    actualAmount,
    Date.now(),
  );
};

export const releaseAllocationInTransaction = async (
  sql: Pick<typeof sqlClient, "unsafe">,
  marketSlug: string,
  reservedAmount: number,
): Promise<void> => {
  await releaseAllocationWithSql(sql, marketSlug, reservedAmount, Date.now());
};
