import sqlClient from "../shared/helpers/sqlClient.js";

export interface IRtKline {
  openTime:      number;
  openPrice:     string;
  highPrice:     string;
  lowPrice:      string;
  closePrice:    string;
  volume:        string;
  quoteVolume:   string;
  trades:        number;
  takerBuyBase:  string;
  takerBuyQuote: string;
  savedAtMs:     number;
}

export const saveRtKline = async (kline: IRtKline): Promise<void> => {
  await sqlClient.unsafe(
    `INSERT INTO binance_kline_rt
       (open_time, open_price, high_price, low_price, close_price,
        volume, quote_volume, trades, taker_buy_base, taker_buy_quote, saved_at_ms)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
     ON CONFLICT (open_time) DO UPDATE SET
       open_price      = EXCLUDED.open_price,
       high_price      = EXCLUDED.high_price,
       low_price       = EXCLUDED.low_price,
       close_price     = EXCLUDED.close_price,
       volume          = EXCLUDED.volume,
       quote_volume    = EXCLUDED.quote_volume,
       trades          = EXCLUDED.trades,
       taker_buy_base  = EXCLUDED.taker_buy_base,
       taker_buy_quote = EXCLUDED.taker_buy_quote,
       saved_at_ms     = EXCLUDED.saved_at_ms`,
    [
      kline.openTime,  kline.openPrice,     kline.highPrice,
      kline.lowPrice,  kline.closePrice,    kline.volume,
      kline.quoteVolume, kline.trades,      kline.takerBuyBase,
      kline.takerBuyQuote, kline.savedAtMs,
    ],
  );
};
