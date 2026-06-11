import {
  Chain,
  ClobClient,
  SignatureTypeV2,
  type ApiKeyCreds,
  type BuilderConfig,
} from "@polymarket/clob-client-v2";
import { Wallet } from "@ethersproject/wallet";
import {
  POLYMARKET_HOST,
  PRIVATE_KEY,
  WALLET_ADDRESS,
  POLYMARKET_API_KEY,
  POLYMARKET_API_SECRET,
  POLYMARKET_API_PASSPHRASE,
  POLYMARKET_BUILDER_CODE,
} from "../shared/constants/config.js";

let client: ClobClient | null = null;
let clobLogFilterInstalled = false;

const installClobRequestErrorLogFilter = (): void => {
  if (clobLogFilterInstalled) return;
  clobLogFilterInstalled = true;

  const originalError = console.error.bind(console);
  console.error = (...args: unknown[]) => {
    if (args[0] !== "[CLOB Client] request error") {
      originalError(...args);
      return;
    }

    const rawPayload = typeof args[1] === "string" ? args[1] : null;
    try {
      const payload = rawPayload ? JSON.parse(rawPayload) : {};
      originalError("[CLOB Client] request error", {
        status: payload.status,
        statusText: payload.statusText,
        data: payload.data,
        error: payload.error,
      });
    } catch {
      originalError("[CLOB Client] request error");
    }
  };
};

export const getClobClient = async (): Promise<ClobClient> => {
  if (client) return client;

  if (!PRIVATE_KEY) {
    throw new Error("PRIVATE_KEY not set in .env");
  }

  const signer = new Wallet(PRIVATE_KEY);

  let creds: ApiKeyCreds;
  if (POLYMARKET_API_KEY) {
    creds = {
      key: POLYMARKET_API_KEY,
      secret: POLYMARKET_API_SECRET,
      passphrase: POLYMARKET_API_PASSPHRASE,
    };
  } else {
    const tempClient = new ClobClient({
      host: POLYMARKET_HOST,
      chain: Chain.POLYGON,
      signer,
    });
    creds = await tempClient.createOrDeriveApiKey();
  }

  const signatureType = WALLET_ADDRESS
    ? SignatureTypeV2.POLY_GNOSIS_SAFE
    : SignatureTypeV2.EOA;
  const builderConfig: BuilderConfig | undefined = POLYMARKET_BUILDER_CODE
    ? { builderCode: POLYMARKET_BUILDER_CODE }
    : undefined;

  installClobRequestErrorLogFilter();

  client = new ClobClient({
    host: POLYMARKET_HOST,
    chain: Chain.POLYGON,
    signer,
    creds,
    signatureType,
    funderAddress: WALLET_ADDRESS || undefined,
    builderConfig,
  });
  console.log(
    `[ORDER-CREATOR] CLOB V2 client initialized signatureType=${signatureType}`,
  );

  return client;
};
