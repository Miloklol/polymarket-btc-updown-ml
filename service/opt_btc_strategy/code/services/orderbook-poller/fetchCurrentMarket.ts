import { GAMMA_API_HOST } from "../shared/constants/config.js";
import { POLYMARKET_15M_INTERVAL_SEC } from "../shared/constants/intervals.js";

export interface IMarketToken {
  tokenId: string;
  outcome: string;
}

export interface ICurrentMarket {
  slug: string;
  tokens: IMarketToken[];
}

export const getCurrentMarketSlug = (timestampMs: number): string => {
  const nowSec = Math.floor(timestampMs / 1000);
  const alignedTs = nowSec - (nowSec % POLYMARKET_15M_INTERVAL_SEC);
  return `btc-updown-15m-${alignedTs}`;
};

export const fetchCurrentMarket = async (
  slug: string,
  signal?: AbortSignal,
): Promise<ICurrentMarket | null> => {
  const url = `${GAMMA_API_HOST}/markets?slug=${slug}`;

  try {
    const response = await fetch(url, { signal });

    if (!response.ok) {
      console.error(`Gamma API error: ${response.status}`);
      return null;
    }

    const data = await response.json();
    if (!Array.isArray(data) || data.length === 0) {
      console.log(`Market ${slug} not found yet`);
      return null;
    }

    const market = data[0];
    const tokens: IMarketToken[] = [];

    if (market.clobTokenIds && market.outcomes) {
      const tokenIds: string[] =
        typeof market.clobTokenIds === "string"
          ? JSON.parse(market.clobTokenIds)
          : market.clobTokenIds;
      const outcomes: string[] =
        typeof market.outcomes === "string"
          ? JSON.parse(market.outcomes)
          : market.outcomes;

      for (let i = 0; i < tokenIds.length; i++) {
        tokens.push({
          tokenId: tokenIds[i]!,
          outcome: (outcomes[i] ?? `outcome_${i}`).toLowerCase(),
        });
      }
    }

    if (tokens.length === 0) {
      console.log(`Market ${slug} has no tokens`);
      return null;
    }

    return { slug, tokens };
  } catch (error) {
    if (signal?.aborted) {
      console.warn(`Gamma API aborted for ${slug}`);
      return null;
    }

    throw error;
  }
};
