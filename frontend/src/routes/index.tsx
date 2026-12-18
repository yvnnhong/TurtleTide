import { createFileRoute } from "@tanstack/react-router";
import { useMemo, useState } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { Accordion } from "@/components/Accordion";
import { WorldMap, type MapPoint } from "@/components/WorldMap";
import { MONTHS, anomalyKey, detectAnomalies, type MonthlyRow } from "@/lib/stl";
import rawSnapshot from "@/data/turtletide.json";

export const Route = createFileRoute("/")({ component: Home });

type SpeciesTotal = { scientific: string; common: string; count: number };

type RawSnapshot = {
  species: SpeciesTotal[];
  basins: string[];
  monthly: [number, number, number, number, number][];
  points: [number, number, number, number, number, number][];
};

type Snapshot = {
  species: SpeciesTotal[];
  monthly: MonthlyRow[];
  points: MapPoint[];
};

function expandSnapshot(raw: RawSnapshot): Snapshot {
  return {
    species: raw.species,
    monthly: raw.monthly.map(([speciesIndex, basinIndex, year, month, count]) => ({
      species: raw.species[speciesIndex]?.scientific ?? "",
      basin: raw.basins[basinIndex] ?? "Other",
      year,
      month,
      count,
    })),
    points: raw.points.map(([lat, lon, speciesIndex, year, month, basinIndex]) => ({
      lat,
      lon,
      species: raw.species[speciesIndex]?.scientific ?? "",
      year,
      month,
      basin: raw.basins[basinIndex] ?? "Other",
    })),
  };
}

const data = expandSnapshot(rawSnapshot as unknown as RawSnapshot);
const numberFormat = new Intl.NumberFormat("en-US");

function Home() {
  const [startYear, setStartYear] = useState(1980);
  const [selected, setSelected] = useState<string[]>(() => data.species.map((species) => species.scientific));

  const endYear = useMemo(() => data.monthly.reduce((max, row) => Math.max(max, row.year), 1980), []);

  const maxStart = Math.max(1980, endYear - 1);

  const countsSince = useMemo(() => {
    const totals = new Map<string, number>();
    for (const row of data.monthly) {
      if (row.year < startYear) continue;
      totals.set(row.species, (totals.get(row.species) ?? 0) + row.count);
    }
    return totals;
  }, [startYear]);

  const anomalies = useMemo(() => {
    return selected.flatMap((species) => detectAnomalies(data.monthly, species, startYear));
  }, [selected, startYear]);

  const anomalyKeys = useMemo(() => {
    return new Set(anomalies.map((item) => anomalyKey(item.species, item.basin, item.year, item.month)));
  }, [anomalies]);

  const visiblePoints = useMemo(() => {
    const active = new Set(selected);
    return data.points.filter((point) => point.year >= startYear && active.has(point.species));
  }, [selected, startYear]);

  const chart = useMemo(() => {
    const active = new Set(selected);
    const totals = new Map<string, number>();
    for (const row of data.monthly) {
      if (row.year < startYear || !active.has(row.species)) continue;
      const key = `${row.year}-${String(row.month).padStart(2, "0")}`;
      totals.set(key, (totals.get(key) ?? 0) + row.count);
    }
    return [...totals.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([label, sightings]) => ({ label, sightings }));
  }, [selected, startYear]);

  const commonName = (scientific: string) =>
    data.species.find((species) => species.scientific === scientific)?.common ?? scientific;

  function toggleSpecies(scientific: string) {
    setSelected((current) =>
      current.includes(scientific) ? current.filter((name) => name !== scientific) : [...current, scientific],
    );
  }

  return (
    <main className="min-h-screen bg-bg text-fg">
      <div className="mx-auto flex max-w-7xl flex-col gap-6 px-4 py-6 md:px-8">
        <header className="flex flex-col gap-2 border-b border-line pb-5">
          <p className="font-mono text-xs tracking-widest text-accent-dim uppercase">OBIS · static snapshot</p>
          <h1 className="font-sans text-4xl font-semibold tracking-tight text-fg">TurtleTide</h1>
          <p className="max-w-3xl font-mono text-sm leading-relaxed text-muted">
            Monthly sighting counts scored with STL, Seasonal-Trend decomposition using LOESS. Drag the start
            year. The seasonal pattern, the anomaly list, and the bright map points recompute from that year
            forward.
          </p>
        </header>

        <section className="flex flex-wrap gap-3" aria-label="Sightings by species">
              {data.species.map((species) => {
                const active = selected.includes(species.scientific);
                const count = countsSince.get(species.scientific) ?? 0;
                const largest = Math.max(...data.species.map((item) => countsSince.get(item.scientific) ?? 0), 1);
                const share = Math.round((count / largest) * 100);
                return (
                  <button
                    key={species.scientific}
                    type="button"
                    onClick={() => toggleSpecies(species.scientific)}
                    aria-pressed={active}
                    className={`min-w-56 flex-1 rounded-lg border px-4 py-4 text-left transition-colors ${
                      active ? "border-accent bg-surface shadow-panel" : "border-line bg-surface-2 opacity-60"
                    }`}
                  >
                    <p className="font-mono text-xs tracking-widest text-accent-dim uppercase">
                      {active ? "In the STL window" : "Excluded"}
                    </p>
                    <p className="mt-2 font-mono text-3xl font-medium text-accent tabular-nums">
                      {numberFormat.format(count)}
                    </p>
                    <p className="mt-1 font-sans text-sm leading-snug text-fg">
                      sightings since {startYear} for {species.common}
                    </p>
                    <p className="mt-1 font-mono text-xs text-muted italic">{species.scientific}</p>
                    <span className="mt-4 block h-1 overflow-hidden rounded-full bg-line">
                      <span className="block h-full bg-accent" style={{ width: `${share}%` }} />
                    </span>
                  </button>
                );
              })}
            </section>

            <div className="grid items-start gap-6 lg:grid-cols-4">
              <aside className="flex flex-col gap-5 lg:col-span-1">
                <div>
                  <Accordion title="Overview" defaultOpen>
                    TurtleTide tracks global sea turtle sightings from the OBIS REST API. STL
                    (Seasonal-Trend decomposition using LOESS) is applied only to monthly sighting counts, not
                    to GPS distance. It learns what each calendar month usually looks like across every year
                    in the window, removes that pattern and the long-term trend, then flags a month when the
                    leftover residual is more than 2 standard deviations from normal.
                  </Accordion>
                  <Accordion title="Technical overview" defaultOpen>
                    A weekly pipeline ingested occurrence records from the OBIS REST API, stored raw JSON in
                    GCS, cleaned and deduplicated them with PySpark on ephemeral Dataproc clusters into a
                    Delta Lake silver layer, then modeled them with dbt into BigQuery gold tables. The
                    monthly counts used here come from that gold reporting layer. This page is a one-time
                    static snapshot from 1980 onward. The year slider, STL, and highlighted points all run in
                    the browser.
                  </Accordion>
                  <Accordion title="Where STL was used">
                    STL ran in the score_anomalies task. Every month in the chosen window is compared with
                    the full multi-year seasonal pattern from the start year forward. Those monthly counts
                    were aggregated in the gold table from the cleaned silver sightings.
                  </Accordion>
                  <Accordion title="Scale">
                    The original pipeline ingested 1.5 million raw occurrence records across 4 species, about
                    500 thousand per species, then reduced them to roughly 102 thousand clean sightings after
                    deduplication. At that volume pandas risks running out of memory on one machine, and
                    Delta Lake needs Spark to write its transaction log. PySpark on Dataproc was the right
                    choice for that scale.
                  </Accordion>
                </div>

                <label className="block rounded-lg border border-line bg-surface px-4 py-4">
                  <span className="flex items-baseline justify-between gap-3">
                    <span className="font-sans text-sm font-semibold">STL start year</span>
                    <span className="font-mono text-lg text-accent">{startYear}</span>
                  </span>
                  <input
                    suppressHydrationWarning
                    className="mt-4 w-full accent-accent"
                    type="range"
                    min={1980}
                    max={maxStart}
                    value={Math.min(startYear, maxStart)}
                    onChange={(event) => setStartYear(Number(event.target.value))}
                    aria-valuetext={`STL window starts in ${startYear}`}
                  />
                  <span className="mt-2 flex justify-between font-mono text-xs text-muted">
                    <span>1980</span>
                    <span>{maxStart}</span>
                  </span>
                  <span className="mt-2 block font-mono text-xs leading-relaxed text-muted">
                    Seasonal pattern and anomalies are fit on every month from {startYear} through the last
                    month with a normal reporting volume. Need at least two full years. A thin, incomplete
                    tail is left out so empty recent months are not flagged.
                  </span>
                </label>

                <section className="rounded-lg border border-line bg-surface">
                  <div className="flex items-baseline justify-between border-b border-line px-4 py-3">
                    <h2 className="font-sans text-sm font-semibold">Anomalous months</h2>
                    <span className="font-mono text-xs text-accent-dim">{anomalies.length}</span>
                  </div>
                  <ul className="max-h-80 overflow-auto">
                    {anomalies.length === 0 && (
                      <li className="px-4 py-4 font-mono text-xs text-muted">
                        No month in this window cleared the 2 standard deviation residual test.
                      </li>
                    )}
                    {anomalies.slice(0, 80).map((item) => (
                      <li
                        key={anomalyKey(item.species, item.basin, item.year, item.month)}
                        className="border-b border-line px-4 py-3 last:border-b-0"
                      >
                        <p className="font-sans text-sm text-fg">
                          {commonName(item.species)} · {MONTHS[(item.month ?? 1) - 1]} {item.year}
                        </p>
                        <p className="mt-1 font-mono text-xs text-muted">
                          {item.basin} · {numberFormat.format(item.count)} sightings ·{" "}
                          {item.residual > 0 ? "above" : "below"} the seasonal pattern
                        </p>
                      </li>
                    ))}
                    {anomalies.length > 80 && (
                      <li className="px-4 py-3 font-mono text-xs text-muted">
                        Showing the 80 most recent of {anomalies.length}.
                      </li>
                    )}
                  </ul>
                </section>
              </aside>

              <div className="flex min-w-0 flex-col gap-4 lg:col-span-3">
                <section className="overflow-hidden rounded-lg border border-line bg-surface">
                  <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line px-4 py-3">
                    <h2 className="font-sans text-sm font-semibold">Sighting locations</h2>
                    <p className="font-mono text-xs text-muted">
                      Bright points are sightings in an anomalous month for that species and ocean basin.
                    </p>
                  </div>
                  <div className="map-stage bg-bg">
                    <WorldMap points={visiblePoints} anomalyKeys={anomalyKeys} />
                  </div>
                </section>

                <section className="rounded-lg border border-line bg-surface px-2 py-4">
                  <h2 className="px-2 pb-2 font-sans text-sm font-semibold">Monthly sightings</h2>
                  <div className="h-64">
                    <ResponsiveContainer width="100%" height="100%">
                      <AreaChart data={chart} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
                        <CartesianGrid stroke="var(--color-line)" strokeDasharray="3 3" />
                        <XAxis
                          dataKey="label"
                          ticks={chart.filter((row) => row.label.endsWith("-01") && Number(row.label.slice(0, 4)) % 5 === 0).map((row) => row.label)}
                          tickFormatter={(value: string) => value.slice(0, 4)}
                          stroke="var(--color-line)"
                          tick={{ fill: "var(--color-muted)", fontSize: 11 }}
                          interval={0}
                        />
                        <YAxis stroke="var(--color-line)" tick={{ fill: "var(--color-muted)", fontSize: 11 }} width={40} />
                        <Tooltip
                          contentStyle={{
                            background: "var(--color-surface)",
                            border: "1px solid var(--color-line)",
                            color: "var(--color-fg)",
                            fontFamily: "var(--font-mono)",
                            fontSize: 12,
                          }}
                        />
                        <Area
                          type="monotone"
                          dataKey="sightings"
                          stroke="var(--color-accent)"
                          fill="var(--color-accent-dim)"
                          fillOpacity={0.28}
                          strokeWidth={1.5}
                        />
                      </AreaChart>
                    </ResponsiveContainer>
                  </div>
                </section>
              </div>
            </div>

        <footer className="border-t border-line pt-4">
          <p className="max-w-3xl font-mono text-xs leading-relaxed text-muted">
            Note: the original weekly live pipeline was discontinued to control cloud costs. This page uses a
            one-time static snapshot of OBIS occurrence records from 1980 onward. The year selector, STL
            anomaly detection, and highlighted points run entirely in the browser on that saved data.
          </p>
        </footer>
      </div>
    </main>
  );
}
