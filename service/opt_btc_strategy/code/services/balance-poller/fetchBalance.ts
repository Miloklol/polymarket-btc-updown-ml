import { POLYGON_RPC_URLS, WALLET_ADDRESS, PUSD_CONTRACT } from "../shared/constants/config.js";

// balanceOf(address) selector = 0x70a08231
const BALANCE_OF_SELECTOR = "0x70a08231";
let lastSuccessfulRpcIndex = 0;

export interface IBalanceFetchResult {
  balance: string;
  sourceRpcUrl: string;
}

const encodeAddress = (address: string): string => {
  return address.replace("0x", "").padStart(64, "0");
};

export const formatSixDecimalTokenBalance = (raw: bigint): string => {
  const integer = raw / 1_000_000n;
  const fraction = (raw % 1_000_000n).toString().padStart(6, "0");
  return `${integer}.${fraction}`;
};

export const parseRpcTokenBalance = (value: string | undefined): string =>
  formatSixDecimalTokenBalance(BigInt(value ?? "0"));

const buildRpcPriorityList = (): string[] => {
  if (POLYGON_RPC_URLS.length === 0) return [];

  return POLYGON_RPC_URLS.map(
    (_, offset) =>
      POLYGON_RPC_URLS[(lastSuccessfulRpcIndex + offset) % POLYGON_RPC_URLS.length]!,
  );
};

const parseBalanceFromRpc = async (
  rpcUrl: string,
  data: string,
): Promise<string | null> => {
  const response = await fetch(rpcUrl, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    signal: AbortSignal.timeout(3_000),
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "eth_call",
      params: [{ to: PUSD_CONTRACT, data }, "latest"],
    }),
  });

  if (!response.ok) {
    console.error(`[BALANCE] Polygon RPC error ${response.status} from ${rpcUrl}`);
    return null;
  }

  const json = (await response.json()) as { result?: string; error?: unknown };

  if (json.error) {
    console.error(`[BALANCE] RPC error from ${rpcUrl}:`, json.error);
    return null;
  }

  return parseRpcTokenBalance(json.result);
};

export const fetchBalance = async (): Promise<IBalanceFetchResult | null> => {
  if (!WALLET_ADDRESS) {
    console.error("WALLET_ADDRESS not set");
    return null;
  }

  const data = BALANCE_OF_SELECTOR + encodeAddress(WALLET_ADDRESS);
  const rpcUrls = buildRpcPriorityList();

  for (const rpcUrl of rpcUrls) {
    try {
      const balance = await parseBalanceFromRpc(rpcUrl, data);
      if (balance === null) continue;

      lastSuccessfulRpcIndex = POLYGON_RPC_URLS.indexOf(rpcUrl);
      return { balance, sourceRpcUrl: rpcUrl };
    } catch (error) {
      console.error(`[BALANCE] Failed via ${rpcUrl}:`, error);
    }
  }

  return null;
};
