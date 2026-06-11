import { stopScript } from "../shared/utils/stopScript.js";
import { sleep } from "../shared/utils/sleep.js";
import { registerProcessLifecycleLogging } from "../shared/utils/registerProcessLifecycleLogging.js";
import { checkAndCreateTables } from "./checkAndCreateTables.js";
import { fetchBalance } from "./fetchBalance.js";
import { saveBalance } from "./saveBalance.js";

import { BALANCE_POLL_INTERVAL_MS } from "../shared/constants/intervals.js";

registerProcessLifecycleLogging("BALANCE-POLLER");

const listener = async () => {
  try {
    console.log("START BALANCE-POLLER");

    await checkAndCreateTables();

    while (true) {
      const balance = await fetchBalance();

      if (balance !== null) {
        await saveBalance(balance.balance, balance.sourceRpcUrl);
        console.log(
          `[BALANCE] ${balance.balance} pUSD via ${balance.sourceRpcUrl} → saved to account_balance`,
        );
      } else {
        console.log("[BALANCE] Failed to fetch balance");
      }

      await sleep(BALANCE_POLL_INTERVAL_MS);
    }
  } catch (error) {
    console.error("balance-poller error", error);
    stopScript();
  }
};

await listener();
