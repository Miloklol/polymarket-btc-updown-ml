export interface IKline {
  openTime: number;
  openPrice: string;
  highPrice: string;
  lowPrice: string;
  closePrice: string;
  volume: string;
  quoteVolume: string;
  trades: number;
  takerBuyBase: string;
  takerBuyQuote: string;
}

const parseKlines = (data: unknown): IKline[] => {
  if (!Array.isArray(data)) return [];
  return data.map((k) => ({
    openTime: k[0],
    openPrice: k[1],
    highPrice: k[2],
    lowPrice: k[3],
    closePrice: k[4],
    volume: k[5],
    quoteVolume: k[7],
    trades: k[8],
    takerBuyBase: k[9],
    takerBuyQuote: k[10],
  }));
};

export const fetchKline = async (): Promise<IKline | null> => {
  const url =
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1s&limit=1";

  const response = await fetch(url);
  if (!response.ok) {
    console.error(`Binance API error: ${response.status}`);
    return null;
  }

  const data = await response.json();
  const klines = parseKlines(data);
  return klines[0] ?? null;
};

interface IFetchKlineBatchParams {
  startTime: number;
  endTime: number;
}

export const fetchKlineBatch = async ({
  startTime,
  endTime,
}: IFetchKlineBatchParams): Promise<IKline[]> => {
  const url = `https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1s&limit=1000&startTime=${startTime}&endTime=${endTime}`;

  const response = await fetch(url);
  if (!response.ok) {
    console.error(`Binance API error: ${response.status}`);
    return [];
  }

  const data = await response.json();
  return parseKlines(data);
};
