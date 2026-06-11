import { GAMMA_API_HOST } from "../constants/config.js";

export interface IGammaMarketBySlug {
  closed?: boolean;
  umaResolutionStatus?: string;
  winning_outcome?: string;
  outcomePrices?: string | string[];
  outcomes?: string | string[];
  conditionId?: string;
  neg_risk?: boolean;
  clobTokenIds?: string | string[];
}

export const fetchGammaMarketBySlug = async (
  slug: string,
  signal?: AbortSignal,
): Promise<IGammaMarketBySlug | null> => {
  const response = await fetch(
    `${GAMMA_API_HOST}/markets/slug/${encodeURIComponent(slug)}`,
    { signal },
  );

  if (response.status === 404) {
    return null;
  }

  if (!response.ok) {
    throw new Error(
      `Gamma slug lookup failed for ${slug}: ${response.status} ${response.statusText}`,
    );
  }

  const payload = (await response.json()) as
    | IGammaMarketBySlug
    | IGammaMarketBySlug[];

  if (Array.isArray(payload)) {
    return payload[0] ?? null;
  }

  return payload ?? null;
};
