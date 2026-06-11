import sqlClient from "../shared/helpers/sqlClient.js";
import { fetchGammaMarketBySlug } from "../shared/polymarket/fetchGammaMarketBySlug.js";
import { redeemPosition } from "./redeemPosition.js";

export interface IOpenPosition {
  id: number;
  market_slug: string;
  token_id: string;
  outcome: string;
  side: string;
  price: number;
  size: number;
  amount: number;
  polymarket_order_id: string | null;
  created_at: number;
  filled_at: number | null;
}

interface GammaMarket {
  closed: boolean;
  umaResolutionStatus?: string;
  winning_outcome?: string;
  outcomePrices?: string;
  outcomes?: string;
  conditionId?: string;
  neg_risk?: boolean;
}

const fetchMarketStatus = async (slug: string): Promise<GammaMarket | null> => {
  console.log(`[SETTLER] Fetching: https://gamma-api.polymarket.com/markets/slug/${slug}`);

  try {
    const market = await fetchGammaMarketBySlug(slug);
    if (!market) {
      console.error(`[SETTLER] Gamma API returned empty payload for slug=${slug}`);
      return null;
    }

    return market as GammaMarket;
  } catch (error: any) {
    console.error(
      `[SETTLER] Gamma API error for slug=${slug}:`,
      error?.message || error,
    );
    return null;
  }
};

const determineResult = (
  market: GammaMarket,
  positionOutcome: string,
): { won: boolean; winningOutcome: string | null } => {
  console.log(`[SETTLER] determineResult: winning_outcome=${market.winning_outcome} outcomePrices=${market.outcomePrices} outcomes=${market.outcomes}`);

  if (market.winning_outcome) {
    const won = market.winning_outcome.toLowerCase() === positionOutcome.toLowerCase();
    console.log(`[SETTLER] Via winning_outcome field: winner=${market.winning_outcome.toLowerCase()} pos=${positionOutcome.toLowerCase()} won=${won}`);
    return { won, winningOutcome: market.winning_outcome.toLowerCase() };
  }

  if (market.outcomePrices && market.outcomes) {
    const prices: string[] =
      typeof market.outcomePrices === "string"
        ? JSON.parse(market.outcomePrices)
        : market.outcomePrices;
    const outcomes: string[] =
      typeof market.outcomes === "string"
        ? JSON.parse(market.outcomes)
        : market.outcomes;

    console.log(`[SETTLER] Parsed prices: ${JSON.stringify(prices)}`);
    console.log(`[SETTLER] Parsed outcomes: ${JSON.stringify(outcomes)}`);

    for (let i = 0; i < outcomes.length; i++) {
      const price = prices[i];
      const outcome = outcomes[i];
      if (price !== undefined && outcome !== undefined && parseFloat(price) === 1) {
        const winner = outcome.toLowerCase();
        const won = winner === positionOutcome.toLowerCase();
        console.log(`[SETTLER] Via outcomePrices: winner=${winner} (price=1 at index ${i}) pos=${positionOutcome.toLowerCase()} won=${won}`);
        return { won, winningOutcome: winner };
      }
    }

    console.warn(`[SETTLER] No outcome with price=1 found!`);
  }

  return { won: false, winningOutcome: null };
};

export const settlePosition = async (pos: IOpenPosition): Promise<void> => {
  console.log(`[SETTLER] ========================================`);
  console.log(`[SETTLER] #${pos.id} START settling ${pos.market_slug}`);
  console.log(`[SETTLER] #${pos.id} outcome=${pos.outcome} side=${pos.side} price=${pos.price} size=${pos.size} amount=${pos.amount}`);

  // Step 1: Fetch market status
  console.log(`[SETTLER] #${pos.id} [STEP 1] Fetching market status...`);
  const market = await fetchMarketStatus(pos.market_slug);

  if (!market) {
    console.log(`[SETTLER] #${pos.id} [STEP 1] FAILED: Market not found in Gamma API`);
    return;
  }

  console.log(`[SETTLER] #${pos.id} [STEP 1] OK: closed=${market.closed} umaStatus=${market.umaResolutionStatus} conditionId=${market.conditionId} negRisk=${market.neg_risk}`);

  // Step 2: Check if resolved
  console.log(`[SETTLER] #${pos.id} [STEP 2] Checking if resolved...`);
  const isResolved = market.closed === true && market.umaResolutionStatus === "resolved";
  if (!isResolved) {
    console.log(`[SETTLER] #${pos.id} [STEP 2] NOT RESOLVED: closed=${market.closed} umaResolutionStatus=${market.umaResolutionStatus}, skipping`);
    return;
  }
  console.log(`[SETTLER] #${pos.id} [STEP 2] OK: Market is resolved`);

  // Step 3: Determine result
  console.log(`[SETTLER] #${pos.id} [STEP 3] Determining result...`);
  const { won, winningOutcome } = determineResult(market, pos.outcome);
  console.log(`[SETTLER] #${pos.id} [STEP 3] Result: won=${won} winningOutcome=${winningOutcome} posOutcome=${pos.outcome}`);

  if (winningOutcome === null) {
    console.warn(`[SETTLER] #${pos.id} [STEP 3] FAILED: Can't determine winner. outcomePrices=${market.outcomePrices} outcomes=${market.outcomes}`);
    return;
  }

  // Step 4: Redeem if won
  console.log(`[SETTLER] #${pos.id} [STEP 4] Redeem check: won=${won} conditionId=${market.conditionId}`);
  if (won && market.conditionId) {
    console.log(`[SETTLER] #${pos.id} [STEP 4] Attempting redeem via Safe... negRisk=${market.neg_risk ?? false} size=${pos.size}`);
    try {
      const negRisk = market.neg_risk ?? false;
      const txHash = await redeemPosition({ conditionId: market.conditionId, negRisk, size: Number(pos.size) });
      console.log(`[SETTLER] #${pos.id} [STEP 4] REDEEM OK: tx=${txHash}`);
    } catch (err: any) {
      console.error(`[SETTLER] #${pos.id} [STEP 4] REDEEM FAILED:`, err.message || err);
      console.error(`[SETTLER] #${pos.id} [STEP 4] Full error:`, err);
      // continue to mark as settled anyway
    }
  } else if (won && !market.conditionId) {
    console.warn(`[SETTLER] #${pos.id} [STEP 4] WON but no conditionId — cannot redeem!`);
  } else {
    console.log(`[SETTLER] #${pos.id} [STEP 4] LOST — no redeem needed`);
  }

  // Step 5: Update DB — market_positions
  const payout = won ? Number(pos.size) : 0;
  const pnl = payout - Number(pos.amount);
  const now = Date.now();
  const newStatus = won ? "won" : "lost";

  console.log(`[SETTLER] #${pos.id} [STEP 5] Updating market_positions: status=${newStatus} payout=${payout} pnl=${pnl} settled_at=${now} winning_outcome=${winningOutcome}`);
  try {
    await sqlClient.unsafe(
      `UPDATE market_positions
       SET status = $1, settled_at = $2, pnl = $3, payout = $4, winning_outcome = $5
       WHERE id = $6`,
      [newStatus, now, pnl, payout, winningOutcome, pos.id],
    );
    console.log(`[SETTLER] #${pos.id} [STEP 5] OK: market_positions updated`);
  } catch (err: any) {
    console.error(`[SETTLER] #${pos.id} [STEP 5] FAILED: market_positions update error:`, err.message || err);
    throw err;
  }

  // Step 6: Record market outcome
  const marketStartMs = parseInt(pos.market_slug.split("-").pop()!) * 1000;
  const outcomeInt = winningOutcome === "up" ? 1 : 0;

  let finalUpPrice: number | null = null;
  let finalDownPrice: number | null = null;
  if (market.outcomePrices && market.outcomes) {
    const prices: string[] =
      typeof market.outcomePrices === "string"
        ? JSON.parse(market.outcomePrices)
        : market.outcomePrices;
    const outcomes: string[] =
      typeof market.outcomes === "string"
        ? JSON.parse(market.outcomes)
        : market.outcomes;
    for (let i = 0; i < outcomes.length; i++) {
      const outcome = outcomes[i];
      const price = prices[i];
      if (outcome === undefined || price === undefined) continue;
      if (outcome.toLowerCase() === "up") finalUpPrice = parseFloat(price);
      if (outcome.toLowerCase() === "down") finalDownPrice = parseFloat(price);
    }
  }

  console.log(`[SETTLER] #${pos.id} [STEP 6] Inserting market_outcomes: slug=${pos.market_slug} startMs=${marketStartMs} outcome=${outcomeInt} upPrice=${finalUpPrice} downPrice=${finalDownPrice}`);
  try {
    await sqlClient.unsafe(
      `INSERT INTO market_outcomes (market_slug, market_start_ms, outcome, final_up_price, final_down_price)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (market_slug) DO NOTHING`,
      [pos.market_slug, marketStartMs, outcomeInt, finalUpPrice, finalDownPrice],
    );
    console.log(`[SETTLER] #${pos.id} [STEP 6] OK: market_outcomes inserted`);
  } catch (err: any) {
    console.error(`[SETTLER] #${pos.id} [STEP 6] FAILED: market_outcomes insert error:`, err.message || err);
  }

  // Step 7: Final summary
  const label = won ? "WIN" : "LOSS";
  console.log(
    `[SETTLER] #${pos.id} [DONE] ${pos.market_slug} ${pos.outcome} → ${label} | ` +
      `payout=$${payout.toFixed(2)} pnl=$${pnl.toFixed(2)} (bought $${Number(pos.amount).toFixed(2)} @ ${Number(pos.price).toFixed(4)})`,
  );
  console.log(`[SETTLER] ========================================`);
};
