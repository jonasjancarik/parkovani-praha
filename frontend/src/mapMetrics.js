import { formatRatio } from "./format.js";

const percent = new Intl.NumberFormat("cs-CZ", { style: "percent", maximumFractionDigits: 1 });
export const MAP_METRICS = {
  pressure: { label: "Oprávnění na místo", breaks: [0.5, 1, 1.5, 2], format: formatRatio },
  occupancy: { label: "Obsazenost", breaks: [0.5, 0.75, 0.9, 1], format: percent.format },
  unpaid: { label: "Podíl neplatících návštěvníků", breaks: [0.05, 0.1, 0.15, 0.2], format: percent.format },
  none: { label: "Bez obarvení" },
};
export const COLORS = ["#f4e3a8", "#a9d2b1", "#59ab9f", "#237782", "#183c59"];
export const NO_DATA = "#bdbbb5";

export function metricColor(metric, value) {
  if (!Number.isFinite(value)) return NO_DATA;
  return COLORS[metric.breaks.filter((limit) => value >= limit).length];
}

export function mapSettings(search) {
  const params = new URLSearchParams(search);
  const metric = params.get("map_metric");
  const layer = params.get("layer");
  return {
    metric: Object.hasOwn(MAP_METRICS, metric) ? metric : "pressure",
    layer: layer === "sections" || (!layer && params.has("section")) ? "sections" : "localities",
  };
}
