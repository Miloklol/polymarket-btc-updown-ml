import type { IStringOrderbookLevel } from "../shared/orderbook/sortAndPadLevels.js";

export type IOrderbookOutcome = "up" | "down";
export type IOrderbookSide = "asks" | "bids";
export type IPriceChangeSide = "BUY" | "SELL";
export type IMarketStreamEventType = "book" | "price_change";

export interface IOrderbookBook {
  asks: IStringOrderbookLevel[];
  bids: IStringOrderbookLevel[];
}

export interface IMergedOrderbookBooks {
  up: IOrderbookBook;
  down: IOrderbookBook;
}

export interface IMarketBookEvent {
  eventType: "book";
  assetId: string;
  marketId: string;
  bids: IStringOrderbookLevel[];
  asks: IStringOrderbookLevel[];
  timestampMs: number;
  hash: string;
}

export interface IMarketPriceChange {
  assetId: string;
  price: string;
  size: string;
  side: IPriceChangeSide;
  hash: string;
  bestBid: string;
  bestAsk: string;
}

export interface IMarketPriceChangeEvent {
  eventType: "price_change";
  marketId: string;
  timestampMs: number;
  changes: IMarketPriceChange[];
}

export type IMarketStreamEvent = IMarketBookEvent | IMarketPriceChangeEvent;

export interface IOrderbookHistorySourceMetadata {
  sourceEventId: string;
  sourceEventType: IMarketStreamEventType;
  sourceEventTimestampMs: number;
  receivedAtMs: number;
}
