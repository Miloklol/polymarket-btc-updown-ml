export const USDCE_CONTRACT = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174";
export const USDC_CONTRACT = USDCE_CONTRACT;
export const PUSD_CONTRACT = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB";
export const COLLATERAL_ONRAMP_CONTRACT = "0x93070a847efEf7F70739046A929D47a521F5B8ee";
export const COLLATERAL_OFFRAMP_CONTRACT = "0x2957922Eb93258b93368531d39fAcCA3B4dC5854";
export const CTF_EXCHANGE_CONTRACT = "0xE111180000d2663C0091e4f400237545B87B996B";
export const NEG_RISK_CTF_EXCHANGE_CONTRACT = "0xe2222d279d744050d28e00520010520000310F59";
export const NEG_RISK_ADAPTER_CONTRACT = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296";
export const CONDITIONAL_TOKENS_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
export const GAMMA_API_HOST = "https://gamma-api.polymarket.com";
export const DOME_API_HOST = "https://api.domeapi.io";
export const POLYMARKET_HOST = "https://clob.polymarket.com";
export const POLYMARKET_MARKET_WS_HOST = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
export const BINANCE_API_HOST = "https://api.binance.com";

const DEFAULT_POLYGON_RPC_URLS = [
  "https://polygon.drpc.org",
  "https://polygon.lava.build",
  "https://polygon-public.nodies.app",
  "https://1rpc.io/matic",
];

const parsePolygonRpcUrls = (value: string | undefined): string[] => {
  if (!value) return [...DEFAULT_POLYGON_RPC_URLS];

  const urls = value
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);

  return urls.length > 0 ? urls : [...DEFAULT_POLYGON_RPC_URLS];
};

export const POLYGON_RPC_URLS = parsePolygonRpcUrls(process.env.POLYGON_RPC_URLS);
export const POLYGON_RPC_URL = POLYGON_RPC_URLS[0]!!;
export const WALLET_ADDRESS = process.env.WALLET_ADDRESS!!;
export const DOME_API_KEY = process.env.DOME_API_KEY!!;
export const PRIVATE_KEY = process.env.PRIVATE_KEY!!;
export const POLYMARKET_API_KEY = process.env.POLYMARKET_API_KEY!!;
export const POLYMARKET_API_SECRET = process.env.POLYMARKET_API_SECRET!!;
export const POLYMARKET_API_PASSPHRASE = process.env.POLYMARKET_API_PASSPHRASE!!;
export const POLYMARKET_BUILDER_CODE = process.env.POLYMARKET_BUILDER_CODE;
