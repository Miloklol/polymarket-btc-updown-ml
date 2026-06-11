import sqlClient from "../shared/helpers/sqlClient.js";

export interface IPendingOrder {
  id: number;
  market_slug: string;
  token_id: string;
  outcome: string;
  side: string;
  price: number;
  size: number;
  amount: number;
  requested_buy_amount: number;
  actual_cash_spent: number;
  actual_size_matched: number;
  avg_fill_price: number | null;
  fees_paid: number | null;
  prediction_id: number | null;
  polymarket_order_id: string | null;
  status: string;
  submit_status: string | null;
  submit_making_amount: number | null;
  submit_taking_amount: number | null;
  submit_response_at: number | null;
  created_at: number;
}

export const getPendingOrders = async (): Promise<IPendingOrder[]> => {
  const rows = await sqlClient.unsafe(
    `SELECT id, market_slug, token_id, outcome, side, price, size, amount,
            requested_buy_amount, actual_cash_spent, actual_size_matched,
            avg_fill_price, fees_paid, prediction_id, polymarket_order_id,
            status, submit_status, submit_making_amount, submit_taking_amount,
            submit_response_at, created_at
     FROM market_positions
     WHERE status IN ('submitting', 'pending', 'submit_unknown')
     ORDER BY created_at ASC, id ASC`,
  );

  return rows.map((row: any) => ({
    id: Number(row.id),
    market_slug: row.market_slug,
    token_id: row.token_id,
    outcome: row.outcome,
    side: row.side,
    price: Number(row.price),
    size: Number(row.size),
    amount: Number(row.amount),
    requested_buy_amount: Number(row.requested_buy_amount ?? 0),
    actual_cash_spent: Number(row.actual_cash_spent ?? 0),
    actual_size_matched: Number(row.actual_size_matched ?? 0),
    avg_fill_price:
      row.avg_fill_price !== null ? Number(row.avg_fill_price) : null,
    fees_paid: row.fees_paid !== null ? Number(row.fees_paid) : null,
    prediction_id:
      row.prediction_id !== null ? Number(row.prediction_id) : null,
    polymarket_order_id: row.polymarket_order_id,
    status: row.status,
    submit_status: row.submit_status,
    submit_making_amount:
      row.submit_making_amount !== null ? Number(row.submit_making_amount) : null,
    submit_taking_amount:
      row.submit_taking_amount !== null ? Number(row.submit_taking_amount) : null,
    submit_response_at:
      row.submit_response_at !== null ? Number(row.submit_response_at) : null,
    created_at: Number(row.created_at),
  }));
};
