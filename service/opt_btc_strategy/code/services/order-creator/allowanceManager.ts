import { AssetType } from "@polymarket/clob-client-v2";
import { getClobClient } from "./clobClient.js";

// updateBalanceAllowance — потенциально дорогой (on-chain/API) вызов.
// Не нужно делать на каждый ордер. Раз в N минут достаточно для поддержания
// approval'а; на startup гарантируем что approval свежий.
const REFRESH_INTERVAL_MS = 5 * 60 * 1000;

let lastRunAt = 0;
let inflight: Promise<void> | null = null;

const runUpdate = async (): Promise<void> => {
  const clob = await getClobClient();
  await clob.updateBalanceAllowance({ asset_type: AssetType.COLLATERAL });
  lastRunAt = Date.now();
  console.log("[ALLOWANCE] updateBalanceAllowance OK");
};

export const refreshAllowanceIfDue = async (force = false): Promise<void> => {
  if (!force && Date.now() - lastRunAt < REFRESH_INTERVAL_MS) {
    return;
  }
  if (inflight) {
    await inflight;
    return;
  }
  inflight = runUpdate().catch((error) => {
    console.error("[ALLOWANCE] updateBalanceAllowance failed:", error);
  }).finally(() => {
    inflight = null;
  });
  await inflight;
};

// Прогрев на старте + таймер
export const startAllowanceMaintenance = (): NodeJS.Timeout => {
  void refreshAllowanceIfDue(true);
  return setInterval(() => {
    void refreshAllowanceIfDue();
  }, REFRESH_INTERVAL_MS);
};
