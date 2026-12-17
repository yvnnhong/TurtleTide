import React, { useEffect, useState } from 'react';
import { MapContainer, TileLayer, CircleMarker, Popup } from 'react-leaflet';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts';
import 'leaflet/dist/leaflet.css';
import './App.css';
import Accordion from './Accordion';
import Pipeline from './Pipeline';

const SPECIES_MAP = {
  "Dermochelys coriacea": "Leatherback",
  "Chelonia mydas": "Green Turtle",
  "Caretta caretta": "Loggerhead",
  "Eretmochelys imbricata": "Hawksbill",
  "Eretmochelys imbricata bissa": "Hawksbill"
};

function App() {
  const [sightings, setSightings] = useState([]);
  const [anomalies, setAnomalies] = useState([]);
  const [selectedSpecies, setSelectedSpecies] = useState([]);
  const [speciesList, setSpeciesList] = useState([]);

  useEffect(() => {
    fetch('/sightings.json')
      .then(res => res.json())
      .then(data => {
        setSightings(data);
        const unique = [...new Set(data.map(d => d.scientific_name))];
        setSpeciesList(unique);
        setSelectedSpecies(unique);
      });

    fetch('/anomalies.json')
      .then(res => res.json())
      .then(data => setAnomalies(data));
  }, []);

  const filtered = sightings.filter(d => selectedSpecies.includes(d.scientific_name));
  const avgSST = filtered.reduce((sum, d) => sum + (parseFloat(d.sea_surface_temp) || 0), 0) / (filtered.length || 1);
  const avgDepth = filtered.reduce((sum, d) => sum + (parseFloat(d.depth) || 0), 0) / (filtered.length || 1);

  const toggleSpecies = (sp) => {
    setSelectedSpecies(prev =>
      prev.includes(sp) ? prev.filter(s => s !== sp) : [...prev, sp]
    );
  };

  return (
    <div className="App" style={{ display: 'flex', gap: '32px', alignItems: 'flex-start' }}>
      <div style={{ width: '28%', minWidth: '280px' }}>
        <header>
          <h1>TurtleTide</h1>
          <Accordion title="Overview" defaultOpen={true}>
            TurtleTide tracks global sea turtle sightings from the OBIS REST API. It detects anomalous patterns by applying STL (Seasonal-Trend decomposition using LOESS) to monthly counts per ocean basin. The algorithm separates normal seasonal nesting cycles from unexpected residuals, then flags months where the residual exceeds 2 standard deviations.
          </Accordion>
          <Accordion title="Technical Overview" defaultOpen={true}>
            A weekly pipeline ingests occurrence records from the OBIS REST API, stores raw JSON in GCS, cleans and deduplicates it with PySpark on ephemeral Dataproc clusters into a Delta Lake silver layer, then models the data with dbt into BigQuery gold tables. STL decomposes monthly sighting counts into trend, seasonal, and residual components and flags basins where the residual exceeds 2 standard deviations. This page shows a static snapshot of the last data pull.
          </Accordion>
          <Accordion title="What is STL?">
            STL (Seasonal-Trend decomposition using LOESS) breaks a time series into three parts: the long-term trend, the repeating seasonal pattern, and the leftover residual. Sea turtle sightings have strong yearly nesting cycles. STL removes those expected seasonal peaks first, so only the residual is checked. Months where the residual is more than 2 standard deviations from the mean are flagged as anomalous. This avoids marking normal nesting seasons as anomalies.
          </Accordion>
          <Accordion title="Where STL Was Used">
            The only thing STL was applied to was the monthly sighting counts, not GPS distance or individual locations. Every month’s normal was compared to the full multi-year STL data. STL learns the typical seasonal pattern for each month (what January usually looks like across all years, what February usually looks like, etc.), removes that pattern and the long-term trend, then checks whether that specific month’s leftover residual is unusually large compared with the normal residual variation. Those monthly counts came from the gold reporting table, which was aggregated from the cleaned silver sightings.
          </Accordion>
          <Accordion title="Scale">
            The pipeline ingested 1.5M+ raw occurrence records across 4 species (roughly 500K per species). After deduplication on occurrence_id and removal of null coordinates, this reduced to roughly 102K clean sightings. At that volume pandas risks running out of memory on a single machine, and Delta Lake requires Spark to write the transaction log. PySpark on Dataproc was the right choice for that scale and allowed the architecture to handle the full OBIS dataset if needed.
          </Accordion>
          <Accordion title="Pipeline">
            <Pipeline />
          </Accordion>
        </header>
      </div>

      <div style={{ flex: 1 }}>
        <div className="filters">
          <strong>Species</strong>
          <div className="species-list">
            {speciesList.map(sp => (
              <label key={sp} className="species-item">
                <input
                  type="checkbox"
                  checked={selectedSpecies.includes(sp)}
                  onChange={() => toggleSpecies(sp)}
                />
                <span className="common-name">{SPECIES_MAP[sp] || "Other"}</span>
                <span className="scientific-name">{sp}</span>
              </label>
            ))}
          </div>
        </div>

        <section>
          <h2>Sighting Locations</h2>
          <div className="map-wrapper">
            <MapContainer
              center={[15, -30]}
              zoom={2}
              minZoom={2}
              maxZoom={12}
              style={{ height: '500px', width: '100%' }}
              scrollWheelZoom={true}
            >
          <TileLayer
            attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
            url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
          />
              {filtered.slice(0, 2000).map((d, i) => (
                <CircleMarker
                  key={i}
                  center={[parseFloat(d.latitude), parseFloat(d.longitude)]}
                  radius={5}
                  pathOptions={{ color: '#00b49c', fillColor: '#00b49c', fillOpacity: 0.7 }}
                >
                  <Popup>
                    <strong>{SPECIES_MAP[d.scientific_name] || "Other"}</strong><br />
                    <em>{d.scientific_name}</em>
                  </Popup>
                </CircleMarker>
              ))}
            </MapContainer>
          </div>
        </section>

        <section>
          <h2>Summary Stats</h2>
          <div className="stats">
            <div className="stat-card">
              <div className="stat-value">{filtered.length.toLocaleString()}</div>
              <div className="stat-label">Total Sightings</div>
            </div>
            <div className="stat-card">
              <div className="stat-value">{avgSST.toFixed(1)}</div>
              <div className="stat-label">Avg SST (°C)</div>
            </div>
            <div className="stat-card">
              <div className="stat-value">{avgDepth.toFixed(1)}</div>
              <div className="stat-label">Avg Depth (m)</div>
            </div>
          </div>
        </section>

        <section>
          <h2>Monthly Sightings</h2>
          <div className="chart-wrapper">
            <ResponsiveContainer width="100%" height={300}>
              <LineChart data={anomalies}>
                <CartesianGrid strokeDasharray="3 3" stroke="#333" />
                <XAxis dataKey="year" stroke="#aaa" />
                <YAxis stroke="#aaa" />
                <Tooltip contentStyle={{ background: '#1a1a1a', border: 'none' }} />
                <Line type="monotone" dataKey="sighting_count" stroke="#0068c9" strokeWidth={2} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </section>
      </div>
    </div>
  );
}

export default App;