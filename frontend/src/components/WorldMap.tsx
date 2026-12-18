import { useEffect, useMemo, useRef } from "react";
import { geoGraticule, geoMercator, geoPath } from "d3-geo";
import { feature } from "topojson-client";
import landTopology from "../data/countries-110m.json";
import { anomalyKey } from "../lib/stl";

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
type View = { x: number; y: number; k: number };

function clamp(x: number, y: number, k: number): View {
  return {
    k,
    x: Math.min(0, Math.max(WIDTH - WIDTH * k, x)),
    y: Math.min(0, Math.max(HEIGHT - HEIGHT * k, y)),
  };
}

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
  const svgRef = useRef<SVGSVGElement | null>(null);
  const groupRef = useRef<SVGGElement | null>(null);
  const drag = useRef<{ x: number; y: number; tx: number; ty: number } | null>(null);
  const current = useRef<View>({ x: 0, y: 0, k: 1 });
  const target = useRef<View>({ x: 0, y: 0, k: 1 });
  const frame = useRef(0);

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

  function paint(view: View) {
    groupRef.current?.setAttribute("transform", `translate(${view.x} ${view.y}) scale(${view.k})`);
  }

  function animate() {
    const from = current.current;
    const to = target.current;
    const next = {
      k: from.k + (to.k - from.k) * 0.18,
      x: from.x + (to.x - from.x) * 0.18,
      y: from.y + (to.y - from.y) * 0.18,
    };
    const settled = Math.abs(to.k - next.k) < 0.002 && Math.abs(to.x - next.x) < 0.3 && Math.abs(to.y - next.y) < 0.3;
    current.current = settled ? to : next;
    paint(current.current);
    frame.current = settled ? 0 : requestAnimationFrame(animate);
  }

  function seek(next: View) {
    target.current = clamp(next.x, next.y, next.k);
    if (!frame.current) frame.current = requestAnimationFrame(animate);
  }

  useEffect(() => {
    paint(current.current);
    const svg = svgRef.current;
    if (!svg) return;
    const onWheel = (event: WheelEvent) => {
      event.preventDefault();
      const rect = svg.getBoundingClientRect();
      const px = ((event.clientX - rect.left) / rect.width) * WIDTH;
      const py = ((event.clientY - rect.top) / rect.height) * HEIGHT;
      const from = target.current;
      const k = Math.min(8, Math.max(1, from.k * Math.exp(-event.deltaY * 0.0016)));
      const ratio = k / from.k;
      seek({ k, x: px - (px - from.x) * ratio, y: py - (py - from.y) * ratio });
    };
    svg.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      svg.removeEventListener("wheel", onWheel);
      if (frame.current) cancelAnimationFrame(frame.current);
    };
  }, []);

  function zoomBy(factor: number) {
    const from = target.current;
    const k = Math.min(8, Math.max(1, from.k * factor));
    const cx = WIDTH / 2;
    const cy = HEIGHT / 2;
    const ratio = k / from.k;
    seek({ k, x: cx - (cx - from.x) * ratio, y: cy - (cy - from.y) * ratio });
  }

  function pointerPoint(event: React.PointerEvent<SVGSVGElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    return {
      x: ((event.clientX - rect.left) / rect.width) * WIDTH,
      y: ((event.clientY - rect.top) / rect.height) * HEIGHT,
    };
  }

  return (
    <div className="map-zoom">
      <div className="map-tools">
        <button type="button" onClick={() => zoomBy(1.35)} aria-label="Zoom in">+</button>
        <button type="button" onClick={() => zoomBy(1 / 1.35)} aria-label="Zoom out">−</button>
        <button type="button" onClick={() => seek({ x: 0, y: 0, k: 1 })} aria-label="Reset map">↺</button>
      </div>
      <svg
        ref={svgRef}
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        className="map-svg"
        role="img"
        aria-label="Sea turtle sighting map. Scroll to zoom, drag to move."
        onPointerDown={(event) => {
          const point = pointerPoint(event);
          drag.current = { x: point.x, y: point.y, tx: current.current.x, ty: current.current.y };
          if (frame.current) cancelAnimationFrame(frame.current);
          frame.current = 0;
          target.current = current.current;
          event.currentTarget.setPointerCapture(event.pointerId);
        }}
        onPointerMove={(event) => {
          if (!drag.current) return;
          const point = pointerPoint(event);
          const next = clamp(
            drag.current.tx + point.x - drag.current.x,
            drag.current.ty + point.y - drag.current.y,
            current.current.k,
          );
          current.current = next;
          target.current = next;
          paint(next);
        }}
        onPointerUp={() => {
          drag.current = null;
        }}
      >
        <rect width={WIDTH} height={HEIGHT} className="fill-ocean" />
        <g ref={groupRef}>
          <path d={MAP.grid} className="stroke-grid" strokeWidth={0.6} vectorEffect="non-scaling-stroke" opacity={0.7} />
          <path d={MAP.land} className="fill-land" strokeWidth={0.6} vectorEffect="non-scaling-stroke" />
          <path d={paths.quiet} className="fill-quiet" opacity={0.72} />
          <path d={paths.flagged} className="fill-hot" filter="url(#anomaly-glow)" />
        </g>
        <defs>
          <filter id="anomaly-glow" x="-40%" y="-40%" width="180%" height="180%">
            <feGaussianBlur stdDeviation="2.2" result="blur" />
            <feMerge>
              <feMergeNode in="blur" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
        </defs>
      </svg>
    </div>
  );
}