import { useMemo } from "react";
import { geoGraticule, geoMercator, geoPath } from "d3-geo";
import { feature } from "topojson-client";
import landTopology from "@/data/countries-110m.json";
import { anomalyKey } from "@/lib/stl";

const WIDTH = 960;
const HEIGHT = 520;

export type MapPoint = {
  lat: number;
  lon: number;
  species: string;
  year: number;
  month: number;
  basin: string;
};

type LandFeature = { type: string };

function mapGeometry() {
  const topology = landTopology as { objects: { land: unknown } };
  const land = feature(topology, topology.objects.land) as LandFeature;
  const frame = {
    type: "Polygon",
    coordinates: [
      [
        [-180, -48],
        [180, -48],
        [180, 68],
        [-180, 68],
        [-180, -48],
      ],
    ],
  };
  const projection = geoMercator().fitExtent(
    [
      [10, 12],
      [WIDTH - 10, HEIGHT - 12],
    ],
    frame,
  );
  const path = geoPath(projection);
  const grid = geoGraticule().step([30, 30]);
  return {
    land: path(land) ?? "",
    grid: path(grid()) ?? "",
    project: projection as unknown as (point: [number, number]) => [number, number] | null,
  };
}

const MAP = mapGeometry();

type WorldMapProps = {
  points: MapPoint[];
  anomalyKeys: Set<string>;
};

function circles(dots: { x: number; y: number }[], radius: number) {
  let path = "";
  for (const dot of dots) {
    const x = dot.x.toFixed(1);
    const y = dot.y.toFixed(1);
    path += `M${x} ${y}m-${radius} 0a${radius} ${radius} 0 1 1 ${radius * 2} 0a${radius} ${radius} 0 1 1 -${radius * 2} 0`;
  }
  return path;
}

export function WorldMap({ points, anomalyKeys }: WorldMapProps) {
  const paths = useMemo(() => {
    const quiet: { x: number; y: number }[] = [];
    const flagged: { x: number; y: number }[] = [];
    for (const point of points) {
      const projected = MAP.project([point.lon, point.lat]);
      if (!projected) continue;
      const dot = { x: projected[0], y: projected[1] };
      if (anomalyKeys.has(anomalyKey(point.species, point.basin, point.year, point.month))) flagged.push(dot);
      else quiet.push(dot);
    }
    return { quiet: circles(quiet, 1.8), flagged: circles(flagged, 3.4) };
  }, [points, anomalyKeys]);

  return (
    <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} className="h-full w-full" role="img" aria-label="Sea turtle sighting map">
      <defs>
        <filter id="anomaly-glow" x="-20%" y="-20%" width="140%" height="140%">
          <feGaussianBlur stdDeviation="2.4" result="blur" />
          <feMerge>
            <feMergeNode in="blur" />
            <feMergeNode in="SourceGraphic" />
          </feMerge>
        </filter>
      </defs>
      <rect width={WIDTH} height={HEIGHT} className="fill-bg" />
      <path d={MAP.grid} className="fill-none stroke-line" strokeWidth={0.6} opacity={0.7} />
      <path d={MAP.land} className="fill-land stroke-land-edge" strokeWidth={0.6} />
      <path d={paths.quiet} className="fill-accent-dim" opacity={0.72} />
      <path d={paths.flagged} className="fill-accent" filter="url(#anomaly-glow)" />
    </svg>
  );
}
