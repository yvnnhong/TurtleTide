declare module "d3-geo" {
  export function geoMercator(): {
    fitExtent(extent: [[number, number], [number, number]], object: unknown): unknown;
    (point: [number, number]): [number, number] | null;
  };
  export function geoPath(projection?: unknown): (object: unknown) => string | null;
  export function geoGraticule(): {
    step(step: [number, number]): {
      (): unknown;
    };
  };
}

declare module "topojson-client" {
  export function feature(topology: unknown, object: unknown): unknown;
}