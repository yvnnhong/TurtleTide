import React, { useEffect, useState } from 'react';
import { MapContainer, TileLayer, CircleMarker, Popup } from 'react-leaflet';
import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, LineChart, Line } from 'recharts';
import 'leaflet/dist/leaflet.css';
import './App.css';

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
    <div className="App">
      <header>
        <h1>TurtleTide</h1>
        <p>Sea turtle occurrence dashboard (static snapshot)</p>
      </header>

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
        <h2>SST Distribution</h2>
        <div className="chart-wrapper">
          <ResponsiveContainer width="100%" height={300}>
            <BarChart data={filtered.filter(d => d.sea_surface_temp).slice(0, 500)}>
              <CartesianGrid strokeDasharray="3 3" stroke="#333" />
              <XAxis dataKey="sea_surface_temp" stroke="#aaa" />
              <YAxis stroke="#aaa" />
              <Tooltip contentStyle={{ background: '#1a1a1a', border: 'none' }} />
              <Bar dataKey="sea_surface_temp" fill="#00b49c" />
            </BarChart>
          </ResponsiveContainer>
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
  );
}

export default App;