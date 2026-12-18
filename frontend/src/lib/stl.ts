export type MonthlyRow = {
  species: string;
  basin: string;
  year: number;
  month: number;
  count: number;
};

export type Anomaly = {
  species: string;
  basin: string;
  year: number;
  month: number;
  count: number;
  residual: number;
};

export function anomalyKey(species: string, basin: string, year: number, month: number) {
  return `${species}|${basin}|${year}|${month}`;
}

function mean(values: ArrayLike<number>) {
  let sum = 0;
  for (let index = 0; index < values.length; index += 1) sum += values[index] ?? 0;
  return values.length === 0 ? 0 : sum / values.length;
}

function stdev(values: ArrayLike<number>, avg: number) {
  if (values.length < 2) return 0;
  let sum = 0;
  for (let index = 0; index < values.length; index += 1) {
    const delta = (values[index] ?? 0) - avg;
    sum += delta * delta;
  }
  return Math.sqrt(sum / values.length);
}

/**
 * Trend step of STL: local linear regression with a tricube kernel.
 * Interior points reduce to a weighted mean because the kernel is symmetric.
 */
function loess(series: Float64Array, halfWindow: number) {
  const length = series.length;
  const trend = new Float64Array(length);
  const weights = new Float64Array(halfWindow + 1);
  const reach = Math.max(halfWindow, 1);
  for (let distance = 0; distance <= halfWindow; distance += 1) {
    const scaled = distance / reach;
    weights[distance] = scaled >= 1 ? 0 : (1 - scaled ** 3) ** 3;
  }

  const interiorStart = halfWindow;
  const interiorEnd = length - 1 - halfWindow;
  for (let index = 0; index < length; index += 1) {
    if (index >= interiorStart && index <= interiorEnd) {
      let weight = weights[0] ?? 0;
      let weighted = weight * (series[index] ?? 0);
      for (let step = 1; step <= halfWindow; step += 1) {
        const kernel = weights[step] ?? 0;
        weight += kernel * 2;
        weighted += kernel * ((series[index - step] ?? 0) + (series[index + step] ?? 0));
      }
      trend[index] = weighted / (weight || 1);
      continue;
    }

    const start = Math.max(0, index - halfWindow);
    const end = Math.min(length - 1, index + halfWindow);
    const span = Math.max(index - start, end - index, 1);
    let weight = 0;
    let weightX = 0;
    let weightY = 0;
    let weightXX = 0;
    let weightXY = 0;
    for (let cursor = start; cursor <= end; cursor += 1) {
      const scaled = Math.abs(index - cursor) / span;
      const kernel = scaled >= 1 ? 0 : (1 - scaled ** 3) ** 3;
      const x = cursor - index;
      const y = series[cursor] ?? 0;
      weight += kernel;
      weightX += kernel * x;
      weightY += kernel * y;
      weightXX += kernel * x * x;
      weightXY += kernel * x * y;
    }
    const denominator = weight * weightXX - weightX * weightX;
    trend[index] =
      denominator === 0 ? weightY / (weight || 1) : (weightXX * weightY - weightX * weightXY) / denominator;
  }
  return trend;
}

function seasonalMeans(values: ArrayLike<number>, months: Uint8Array) {
  const sums = new Float64Array(13);
  const counts = new Uint16Array(13);
  for (let index = 0; index < values.length; index += 1) {
    const month = months[index] ?? 1;
    sums[month] = (sums[month] ?? 0) + (values[index] ?? 0);
    counts[month] = (counts[month] ?? 0) + 1;
  }
  const seasonal = new Float64Array(13);
  let center = 0;
  let used = 0;
  for (let month = 1; month <= 12; month += 1) {
    const count = counts[month] ?? 0;
    if (!count) continue;
    seasonal[month] = (sums[month] ?? 0) / count;
    center += seasonal[month] ?? 0;
    used += 1;
  }
  center = used === 0 ? 0 : center / used;
  for (let month = 1; month <= 12; month += 1) seasonal[month] = (seasonal[month] ?? 0) - center;
  return seasonal;
}

/** Last month whose species total is still a real reporting month, not a thin tail. */
function seriesEnd(rows: MonthlyRow[], species: string, startYear: number) {
  const totals = new Map<number, number>();
  for (const row of rows) {
    if (row.species !== species || row.year < startYear) continue;
    const key = row.year * 12 + row.month;
    totals.set(key, (totals.get(key) ?? 0) + row.count);
  }
  if (totals.size === 0) return null;
  const sorted = [...totals.values()].sort((left, right) => left - right);
  const median = sorted[Math.floor(sorted.length / 2)] ?? 0;
  const floor = Math.max(1, median * 0.25);
  let end = 0;
  for (const [key, count] of totals) {
    if (count >= floor && key > end) end = key;
  }
  if (end === 0) return null;
  return { year: Math.floor((end - 1) / 12), month: ((end - 1) % 12) + 1 };
}

const cache = new Map<string, Anomaly[]>();

export function detectAnomalies(rows: MonthlyRow[], species: string, startYear: number): Anomaly[] {
  const cacheKey = `${species}|${startYear}|${rows.length}`;
  const cached = cache.get(cacheKey);
  if (cached) return cached;

  const end = seriesEnd(rows, species, startYear);
  const flagged: Anomaly[] = [];
  if (!end) {
    cache.set(cacheKey, flagged);
    return flagged;
  }

  const grouped = new Map<string, Map<string, number>>();
  for (const row of rows) {
    if (row.species !== species || row.year < startYear) continue;
    if (row.year > end.year || (row.year === end.year && row.month > end.month)) continue;
    let basin = grouped.get(row.basin);
    if (!basin) {
      basin = new Map();
      grouped.set(row.basin, basin);
    }
    basin.set(`${row.year}-${row.month}`, row.count);
  }

  for (const [basin, byMonth] of grouped) {
    const span = (end.year - startYear) * 12 + end.month;
    if (span < 24) continue;

    const counts = new Float64Array(span);
    const months = new Uint8Array(span);
    let cursor = 0;
    for (let year = startYear; year <= end.year; year += 1) {
      const lastMonth = year === end.year ? end.month : 12;
      for (let month = 1; month <= lastMonth; month += 1) {
        counts[cursor] = byMonth.get(`${year}-${month}`) ?? 0;
        months[cursor] = month;
        cursor += 1;
      }
    }

    const firstSeason = seasonalMeans(counts, months);
    const deseasoned = new Float64Array(span);
    for (let index = 0; index < span; index += 1) {
      deseasoned[index] = (counts[index] ?? 0) - (firstSeason[months[index] ?? 1] ?? 0);
    }
    const trend = loess(deseasoned, Math.max(8, Math.round(span * 0.08)));
    const detrended = new Float64Array(span);
    for (let index = 0; index < span; index += 1) {
      detrended[index] = (counts[index] ?? 0) - (trend[index] ?? 0);
    }
    const seasonal = seasonalMeans(detrended, months);
    const residuals = new Float64Array(span);
    for (let index = 0; index < span; index += 1) {
      residuals[index] =
        (counts[index] ?? 0) - (trend[index] ?? 0) - (seasonal[months[index] ?? 1] ?? 0);
    }
    const average = mean(residuals);
    const deviation = stdev(residuals, average);
    if (deviation === 0) continue;

    const limit = 2 * deviation;
    for (let index = 0; index < span; index += 1) {
      const residual = residuals[index] ?? 0;
      if (Math.abs(residual - average) <= limit) continue;
      const month = months[index] ?? 1;
      const year = startYear + Math.floor(index / 12);
      flagged.push({
        species,
        basin,
        year,
        month,
        count: counts[index] ?? 0,
        residual,
      });
    }
  }

  flagged.sort((left, right) => right.year - left.year || right.month - left.month || left.basin.localeCompare(right.basin));
  cache.set(cacheKey, flagged);
  return flagged;
}

export const MONTHS = [
  "January",
  "February",
  "March",
  "April",
  "May",
  "June",
  "July",
  "August",
  "September",
  "October",
  "November",
  "December",
];
