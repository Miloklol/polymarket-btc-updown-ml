import { sortAndPadLevels } from "../shared/orderbook/sortAndPadLevels.js";
import type { IMergedOrderbookBooks, IOrderbookOutcome } from "./orderbookTypes.js";

const OUTCOMES: IOrderbookOutcome[] = ["up", "down"];

export const buildOrderbookSnapshotValues = (books: IMergedOrderbookBooks): number[] => {
  const normalized = {
    up: {
      asks: sortAndPadLevels(books.up.asks, true),
      bids: sortAndPadLevels(books.up.bids, false),
    },
    down: {
      asks: sortAndPadLevels(books.down.asks, true),
      bids: sortAndPadLevels(books.down.bids, false),
    },
  };

  const values: number[] = [];

  for (let index = 0; index < 10; index += 1) {
    for (const outcome of OUTCOMES) {
      const ask = normalized[outcome].asks[index]!;
      const bid = normalized[outcome].bids[index]!;

      values.push(ask.price, ask.amount, bid.price, bid.amount);
    }
  }

  return values;
};
