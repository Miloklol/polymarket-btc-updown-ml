import {
  createPublicClient,
  createWalletClient,
  fallback,
  http,
  encodeFunctionData,
  parseAbi,
  zeroHash,
  zeroAddress,
  pad,
  concat,
  toHex,
} from "viem";
import { polygon } from "viem/chains";
import { privateKeyToAccount } from "viem/accounts";
import {
  POLYGON_RPC_URLS,
  PRIVATE_KEY,
  WALLET_ADDRESS,
  CONDITIONAL_TOKENS_CONTRACT,
  NEG_RISK_ADAPTER_CONTRACT,
  PUSD_CONTRACT,
} from "../shared/constants/config.js";

const ctfAbi = parseAbi([
  "function redeemPositions(address collateralToken, bytes32 parentCollectionId, bytes32 conditionId, uint256[] indexSets)",
]);

const negRiskAbi = parseAbi([
  "function redeemPositions(bytes32 conditionId, uint256[] amounts)",
]);

const safeAbi = parseAbi([
  "function execTransaction(address to, uint256 value, bytes data, uint8 operation, uint256 safeTxGas, uint256 baseGas, uint256 gasPrice, address gasToken, address refundReceiver, bytes signatures) payable returns (bool)",
]);

const account = privateKeyToAccount(`0x${PRIVATE_KEY.replace(/^0x/, "")}`);
const safeAddress = WALLET_ADDRESS as `0x${string}`;

console.log(`[REDEEM] EOA address: ${account.address}`);
console.log(`[REDEEM] Safe address: ${safeAddress}`);
console.log(`[REDEEM] RPCs: ${POLYGON_RPC_URLS.join(", ")}`);

const polygonRpcTransport = fallback(
  POLYGON_RPC_URLS.map((url) =>
    http(url, {
      retryCount: 0,
    }),
  ),
);

const publicClient = createPublicClient({
  chain: polygon,
  transport: polygonRpcTransport,
});

const walletClient = createWalletClient({
  account,
  chain: polygon,
  transport: polygonRpcTransport,
});

// Pre-validated signature for 1/1 Safe where msg.sender is the owner
const buildPreValidatedSignature = (ownerAddress: `0x${string}`): `0x${string}` => {
  const ownerPadded = pad(ownerAddress, { size: 32 });
  const dataPadded = pad(toHex(0), { size: 32 });
  const sigType = "01" as const;
  const sig = concat([ownerPadded, dataPadded, `0x${sigType}`]) as `0x${string}`;
  console.log(`[REDEEM] Built pre-validated signature for owner ${ownerAddress}: ${sig.slice(0, 40)}...`);
  return sig;
};

const execViaSafe = async (to: `0x${string}`, data: `0x${string}`): Promise<string> => {
  console.log(`[REDEEM] execViaSafe: to=${to} dataLen=${data.length}`);
  const signature = buildPreValidatedSignature(account.address);

  console.log(`[REDEEM] Sending execTransaction to Safe ${safeAddress}...`);
  let hash: `0x${string}`;
  try {
    hash = await walletClient.writeContract({
      address: safeAddress,
      abi: safeAbi,
      functionName: "execTransaction",
      chain: polygon,
      account,
      args: [
        to,            // to
        0n,            // value
        data,          // data
        0,             // operation (Call)
        0n,            // safeTxGas
        0n,            // baseGas
        0n,            // gasPrice
        zeroAddress,   // gasToken
        zeroAddress,   // refundReceiver
        signature,     // pre-validated owner signature
      ],
    });
    console.log(`[REDEEM] Transaction sent, hash: ${hash}`);
  } catch (err: any) {
    console.error(`[REDEEM] writeContract failed:`, err.message || err);
    throw err;
  }

  console.log(`[REDEEM] Waiting for receipt (timeout 60s)...`);
  let receipt;
  try {
    receipt = await publicClient.waitForTransactionReceipt({ hash, timeout: 60_000 });
    console.log(`[REDEEM] Receipt received: status=${receipt.status} gasUsed=${receipt.gasUsed} blockNumber=${receipt.blockNumber}`);
  } catch (err: any) {
    console.error(`[REDEEM] waitForTransactionReceipt failed:`, err.message || err);
    throw err;
  }

  if (receipt.status === "reverted") {
    console.error(`[REDEEM] Transaction REVERTED! tx: ${hash}`);
    throw new Error(`Safe execTransaction reverted, tx: ${hash}`);
  }

  console.log(`[REDEEM] Transaction confirmed successfully: ${hash}`);
  return hash;
};

export interface IRedeemParams {
  conditionId: string;
  negRisk: boolean;
  size: number;
}

export const redeemPosition = async (params: IRedeemParams): Promise<string> => {
  console.log(`[REDEEM] === START REDEEM ===`);
  console.log(`[REDEEM] conditionId: ${params.conditionId}`);
  console.log(`[REDEEM] negRisk: ${params.negRisk}`);
  console.log(`[REDEEM] size: ${params.size}`);

  const conditionId = params.conditionId as `0x${string}`;

  let to: `0x${string}`;
  let data: `0x${string}`;

  if (params.negRisk) {
    const sharesBase = BigInt(Math.floor(params.size * 1e6));
    console.log(`[REDEEM] NegRisk path: sharesBase=${sharesBase} contract=${NEG_RISK_ADAPTER_CONTRACT}`);
    to = NEG_RISK_ADAPTER_CONTRACT as `0x${string}`;
    data = encodeFunctionData({
      abi: negRiskAbi,
      functionName: "redeemPositions",
      args: [conditionId, [sharesBase, 0n]],
    });
  } else {
    console.log(`[REDEEM] Binary CTF path: contract=${CONDITIONAL_TOKENS_CONTRACT} collateral=${PUSD_CONTRACT} indexSets=[1,2]`);
    to = CONDITIONAL_TOKENS_CONTRACT as `0x${string}`;
    data = encodeFunctionData({
      abi: ctfAbi,
      functionName: "redeemPositions",
      args: [
        PUSD_CONTRACT as `0x${string}`,
        zeroHash,
        conditionId,
        [1n, 2n],
      ],
    });
  }

  console.log(`[REDEEM] Encoded calldata: ${data.slice(0, 74)}...`);
  console.log(`[REDEEM] Calling execViaSafe...`);

  const txHash = await execViaSafe(to, data);
  console.log(`[REDEEM] === REDEEM COMPLETE: ${txHash} ===`);
  return txHash;
};
