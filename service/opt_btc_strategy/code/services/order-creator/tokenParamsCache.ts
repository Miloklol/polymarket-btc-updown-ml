import { getClobClient } from "./clobClient.js";

// tickSize и negRisk не меняются для tokenId внутри 15-минутного маркета.
// Фетчим один раз per token, кэшируем на длину маркета (15 минут + запас).
const CACHE_TTL_MS = 16 * 60 * 1000;

interface ICachedParams {
  tickSize: Awaited<ReturnType<Awaited<ReturnType<typeof getClobClient>>["getTickSize"]>>;
  negRisk: Awaited<ReturnType<Awaited<ReturnType<typeof getClobClient>>["getNegRisk"]>>;
  fetchedAt: number;
}

const cache = new Map<string, ICachedParams>();
const inflight = new Map<string, Promise<ICachedParams>>();

const fetchParams = async (tokenId: string): Promise<ICachedParams> => {
  const clob = await getClobClient();
  const [tickSize, negRisk] = await Promise.all([
    clob.getTickSize(tokenId),
    clob.getNegRisk(tokenId),
  ]);
  return { tickSize, negRisk, fetchedAt: Date.now() };
};

export const getTokenParams = async (
  tokenId: string,
): Promise<{
  tickSize: ICachedParams["tickSize"];
  negRisk: ICachedParams["negRisk"];
}> => {
  const hit = cache.get(tokenId);
  if (hit && Date.now() - hit.fetchedAt < CACHE_TTL_MS) {
    return { tickSize: hit.tickSize, negRisk: hit.negRisk };
  }

  // Один inflight per token — параллельные запросы делят результат
  let pending = inflight.get(tokenId);
  if (!pending) {
    pending = fetchParams(tokenId).finally(() => {
      inflight.delete(tokenId);
    });
    inflight.set(tokenId, pending);
  }

  const params = await pending;
  cache.set(tokenId, params);
  return { tickSize: params.tickSize, negRisk: params.negRisk };
};

export const invalidateTokenParams = (tokenId?: string): void => {
  if (tokenId) {
    cache.delete(tokenId);
  } else {
    cache.clear();
  }
};

// Прогрев на старте — чтобы первый ордер не платил latency на 2 API-вызова
export const prewarmTokenParams = async (
  tokenIds: string[],
): Promise<void> => {
  await Promise.allSettled(tokenIds.map((tokenId) => getTokenParams(tokenId)));
};
