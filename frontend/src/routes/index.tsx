import { useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Accordion } from "../components/Accordion";
import { WorldMap, type MapPoint } from "../components/WorldMap";
import { MONTHS, anomalyKey, detectAnomalies, type MonthlyRow } from "../lib/stl";
import rawSnapshot from "../data/turtletide.json";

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

type TipEntry = { dataKey?: string | number; value?: number | string; color?: string; name?: string };

const LINE_COLORS = ["#66FCF1", "#9BE7A8", "#F0C95A", "#E7A0C9"];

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

function ChartTip({ active, label, payload }: { active?: boolean; label?: string | number; payload?: TipEntry[] }) {
  const item = payload?.[0];
  if (!active || !item || item.value == null || label == null) return null;
  const [year, month] = String(label).split("-");
  const count = Number(item.value);
  return (
    <div className="tip">
      <p style={{ color: item.color }}>
        In {MONTHS[Number(month) - 1]} {year}, {numberFormat.format(count)} {item.name} {count === 1 ? "turtle was" : "turtles were"} spotted.
      </p>
    </div>
  );
}

export default function Home() {
  const [startYear, setStartYear] = useState(1980);
  const [selected, setSelected] = useState<string[]>(() => data.species.map((species) => species.scientific));
  const endYear = useMemo(() => data.monthly.reduce((max, row) => Math.max(max, row.year), 1980), []);
  const maxStart = Math.max(1950, endYear - 1);

  const countsSince = useMemo(() => {
    const totals = new Map<string, number>();
    for (const row of data.monthly) {
      if (row.year < startYear) continue;
      totals.set(row.species, (totals.get(row.species) ?? 0) + row.count);
    }
    return totals;
  }, [startYear]);

  const anomalies = useMemo(
    () => selected.flatMap((species) => detectAnomalies(data.monthly, species, startYear)),
    [selected, startYear],
  );
  const anomalyKeys = useMemo(
    () => new Set(anomalies.map((item) => anomalyKey(item.species, item.basin, item.year, item.month))),
    [anomalies],
  );
  const visiblePoints = useMemo(() => {
    const active = new Set(selected);
    return data.points.filter((point) => point.year >= startYear && active.has(point.species));
  }, [selected, startYear]);
  const chart = useMemo(() => {
    const active = new Set(selected);
    const byMonth = new Map<string, Record<string, string | number>>();
    for (const row of data.monthly) {
      if (row.year < startYear || !active.has(row.species)) continue;
      const key = `${row.year}-${String(row.month).padStart(2, "0")}`;
      const entry = byMonth.get(key) ?? { label: key };
      entry[row.species] = Number(entry[row.species] ?? 0) + row.count;
      byMonth.set(key, entry);
    }
    return [...byMonth.values()].sort((left, right) => String(left.label).localeCompare(String(right.label)));
  }, [selected, startYear]);

  const commonName = (scientific: string) =>
    data.species.find((species) => species.scientific === scientific)?.common ?? scientific;

  function toggleSpecies(scientific: string) {
    setSelected((currentSelection) =>
      currentSelection.includes(scientific)
        ? currentSelection.filter((name) => name !== scientific)
        : [...currentSelection, scientific],
    );
  }

  return (
    <main className="page">
      <div className="wrap">
        <header>
          <p className="kicker">OBIS · static snapshot</p>
          <h1>TurtleTide</h1>
          <p className="lede">
            Sightings are scored with STL (Seasonal-Trend decomposition using LOESS). Drag the year to start
            from then. Click a card to show or hide a species. The longest bar is the species with the most
            sightings. Bright dots are unusual months.
          </p>
        </header>

        <section className="species" aria-label="Sightings by species">
          {data.species.map((species) => {
            const active = selected.includes(species.scientific);
            const count = countsSince.get(species.scientific) ?? 0;
            const largest = Math.max(...data.species.map((item) => countsSince.get(item.scientific) ?? 0), 1);
            const share = Math.round((count / largest) * 100);
            return (
              <button
                key={species.scientific}
                type="button"
                className={active ? "card on" : "card"}
                aria-pressed={active}
                onClick={() => toggleSpecies(species.scientific)}
              >
                <p className="card-label">{active ? "Showing" : "Hidden"}</p>
                <p className="count">{numberFormat.format(count)}</p>
                <p className="card-line">{species.common} sightings since {startYear}</p>
                <p className="latin">{species.scientific}</p>
                <span className="meter"><span style={{ width: `${share}%` }} /></span>
              </button>
            );
          })}
        </section>

        <div className="layout">
          <aside className="side">
            <div>
              <Accordion title="Overview" defaultOpen>
                TurtleTide tracks global sea turtle sightings from the OBIS REST API. STL (Seasonal-Trend decomposition using LOESS) is applied only to monthly sighting counts, not to GPS distance. It learns what each calendar month usually looks like across every year in the window, removes that pattern and the long-term trend, then flags a month when the leftover residual is more than 2 standard deviations from normal.
              </Accordion>
              <Accordion title="Technical overview" defaultOpen>
                A weekly pipeline ingested occurrence records from the OBIS REST API, stored raw JSON in GCS, cleaned and deduplicated them with PySpark on ephemeral Dataproc clusters into a Delta Lake silver layer, then modeled them with dbt into BigQuery gold tables. The monthly counts used here come from that gold reporting layer. This page is a one-time static snapshot from 1980 onward. The year slider, STL, and highlighted points all run in the browser.
              </Accordion>
              <Accordion title="Where STL was used">
                STL ran in the score_anomalies task. Every month in the chosen window is compared with the full multi-year seasonal pattern from the start year forward. Those monthly counts were aggregated in the gold table from the cleaned silver sightings.
              </Accordion>
              <Accordion title="Scale">
                The original pipeline ingested 1.5 million raw occurrence records across 4 species, about 500 thousand per species, then reduced them to roughly 102 thousand clean sightings after deduplication. At that volume pandas risks running out of memory on one machine, and Delta Lake needs Spark to write its transaction log. PySpark on Dataproc was the right choice for that scale.
              </Accordion>
            </div>
            <label className="panel slider">
              <span className="slider-row">
                <span>Count from</span>
                <span className="year">{startYear}</span>
              </span>
              <input
                type="range"
                min={1950}
                max={maxStart}
                value={Math.min(startYear, maxStart)}
                onChange={(event) => setStartYear(Number(event.target.value))}
                aria-valuetext={`Counts start in ${startYear}`}
              />
              <span className="ends"><span>1950</span><span>{maxStart}</span></span>
              <span className="note">
                Seasonal pattern and anomalies are fit on every month from {startYear} through the last month with a normal reporting volume. Need at least two full years.
              </span>
            </label>
          </aside>
          <section className="panel">
            <div className="map-head">
              <h2>Sighting locations</h2>
              <p className="meta">Bright points are sightings in an anomalous month for that species and ocean basin.</p>
            </div>
            <div className="map-stage">
              <WorldMap points={visiblePoints} anomalyKeys={anomalyKeys} />
            </div>
          </section>
        </div>

        <div className="split">
          <section className="panel chart">
            <h2>Monthly sightings</h2>
            <ul className="legend">
              {data.species.map((species, index) => (
                <li key={species.scientific} className={selected.includes(species.scientific) ? "" : "off"}>
                  <span style={{ background: LINE_COLORS[index] }} />
                  {species.common}
                </li>
              ))}
            </ul>
            <div className="chart-box">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={chart} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
                  <CartesianGrid stroke="#2c3846" strokeDasharray="3 3" />
                  <XAxis
                    dataKey="label"
                    ticks={chart.filter((row) => String(row.label).endsWith("-01") && Number(String(row.label).slice(0, 4)) % 5 === 0).map((row) => String(row.label))}
                    tickFormatter={(value: string) => value.slice(0, 4)}
                    stroke="#2c3846"
                    tick={{ fill: "#8d939c", fontSize: 11 }}
                    interval={0}
                  />
                  <YAxis stroke="#2c3846" tick={{ fill: "#8d939c", fontSize: 11 }} width={40} />
                  <Tooltip shared={false} content={<ChartTip />} />
                  {data.species.map((species, index) =>
                    selected.includes(species.scientific) ? (
                      <Line
                        key={species.scientific}
                        type="monotone"
                        dataKey={species.scientific}
                        name={species.common}
                        stroke={LINE_COLORS[index]}
                        strokeWidth={1.7}
                        dot={false}
                        activeDot={{ r: 4 }}
                      />
                    ) : null,
                  )}
                </LineChart>
              </ResponsiveContainer>
            </div>
          </section>
          <section className="panel anomalies">
            <div className="anomaly-head">
              <h2>Anomalous months</h2>
              <span className="meta">{anomalies.length}</span>
            </div>
            <ul className="anomaly-list">
              {anomalies.length === 0 && (
                <li className="meta">No month in this window cleared the 2 standard deviation residual test.</li>
              )}
              {anomalies.slice(0, 80).map((item) => (
                <li key={anomalyKey(item.species, item.basin, item.year, item.month)}>
                  <p>{commonName(item.species)} · {MONTHS[(item.month ?? 1) - 1]} {item.year}</p>
                  <p className="meta">
                    {item.basin} · {numberFormat.format(item.count)} sightings · {item.residual > 0 ? "above" : "below"} the seasonal pattern
                  </p>
                </li>
              ))}
            </ul>
          </section>
        </div>

        <footer>
          <p className="note">
            Note: the original weekly live pipeline was discontinued to control cloud costs. This page uses a one-time static snapshot of OBIS occurrence records from 1980 onward. The year selector, STL anomaly detection, and highlighted points run entirely in the browser on that saved data.
          </p>
        </footer>
      </div>
    </main>
  );
}