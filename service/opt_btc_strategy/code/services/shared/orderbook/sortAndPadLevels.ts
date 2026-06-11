export interface IStringOrderbookLevel {
  price: string;
  size: string;
}

export interface INormalizedOrderbookLevel {
  price: number;
  amount: number;
}

export const sortAndPadLevels = (
  levels: IStringOrderbookLevel[],
  ascending: boolean,
  depth = 10,
): INormalizedOrderbookLevel[] => {
  const parsed = levels.map((level) => ({
    price: Number.parseFloat(level.price),
    amount: Number.parseFloat(level.size),
  }));

  parsed.sort((left, right) => (ascending ? left.price - right.price : right.price - left.price));

  const normalized = parsed.slice(0, depth);
  while (normalized.length < depth) {
    normalized.push({ price: 0, amount: 0 });
  }

  return normalized;
};
