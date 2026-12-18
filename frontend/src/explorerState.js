export const DEFAULT_FILTERS = {
  start: "",
  end: "",
  castDne: ["Po-Pá", "Po-Pá (MPD)", "So-Ne", "noc"],
  districts: [],
  localities: [],
  sections: [],
  zoneTypes: ["MIX", "OST", "RES", "VIS"],
  sameZones: false,
};

const VALID_VIEWS = new Set(["charts", "table", "map"]);
const VALID_METRICS = new Set(["permits-spaces", "pressure"]);

export function initialStateFromSearch(search) {
  const params = new URLSearchParams(search);
  const view = params.get("view");
  const metric = params.get("metric");
  return {
    view: VALID_VIEWS.has(view) ? view : "charts",
    metric: VALID_METRICS.has(metric) ? metric : "permits-spaces",
    socialAsResidents: params.get("social") !== "separate",
    filters: {
      start: params.get("start") ?? "",
      end: params.get("end") ?? "",
      castDne: params.has("cast_dne") ? params.getAll("cast_dne") : DEFAULT_FILTERS.castDne,
      districts: params.getAll("district"),
      localities: params.getAll("zsj"),
      sections: params.getAll("section"),
      zoneTypes: params.has("zone_type") ? params.getAll("zone_type") : DEFAULT_FILTERS.zoneTypes,
      sameZones: params.get("same_zones") === "true",
    },
  };
}

export function queryFor(filters) {
  const params = new URLSearchParams();
  if (filters.start) params.set("start", filters.start);
  if (filters.end) params.set("end", filters.end);
  filters.castDne.forEach((value) => params.append("cast_dne", value));
  filters.districts.forEach((value) => params.append("district", value));
  filters.localities.forEach((value) => params.append("zsj", value));
  filters.sections.forEach((value) => params.append("section", value));
  filters.zoneTypes.forEach((value) => params.append("zone_type", value));
  if (filters.sameZones) params.set("same_zones", "true");
  return params.toString();
}

export function sameSelection(first, second) {
  return first.length === second.length && first.every((value) => second.includes(value));
}

export function defaultFiltersFor(options) {
  if (!options) return DEFAULT_FILTERS;
  return {
    ...DEFAULT_FILTERS,
    castDne: DEFAULT_FILTERS.castDne.filter((value) => options.cast_dne.includes(value)),
    zoneTypes: DEFAULT_FILTERS.zoneTypes.filter((value) => options.zone_types.includes(value)),
  };
}

export function minimumFromSearch(search) {
  const value = new URLSearchParams(search).get("min_spaces");
  return ["0", "50", "100", "200"].includes(value) ? Number(value) : 50;
}

export function stateToSearch(filters, view, metric, socialAsResidents = true, minSpaces = 50) {
  const params = new URLSearchParams({ page: "explorer" });
  if (filters.start) params.set("start", filters.start);
  if (filters.end) params.set("end", filters.end);
  if (!sameSelection(filters.castDne, DEFAULT_FILTERS.castDne)) {
    filters.castDne.forEach((value) => params.append("cast_dne", value));
  }
  filters.districts.forEach((value) => params.append("district", value));
  filters.localities.forEach((value) => params.append("zsj", value));
  filters.sections.forEach((value) => params.append("section", value));
  if (!sameSelection(filters.zoneTypes, DEFAULT_FILTERS.zoneTypes)) {
    filters.zoneTypes.forEach((value) => params.append("zone_type", value));
  }
  if (filters.sameZones) params.set("same_zones", "true");
  if (view !== "charts") params.set("view", view);
  if (metric !== "permits-spaces") params.set("metric", metric);
  if (minSpaces !== 50) params.set("min_spaces", String(minSpaces));
  if (!socialAsResidents) params.set("social", "separate");
  return params.toString();
}

export function monthStart(value) {
  return value ? `${value}-01` : "";
}

export function monthEnd(value) {
  if (!value) return "";
  const [year, month] = value.split("-").map(Number);
  return new Date(Date.UTC(year, month, 0)).toISOString().slice(0, 10);
}

export function selectionIsAll(selected, available) {
  return selected.length === 0
    || (selected.length === available.length && available.every((value) => selected.includes(value)));
}

// A locality can cross district lines. Match the complete row before deduplicating.
export function placeChoices(places, districts, localities) {
  const names = new Map();
  const sections = new Map();
  for (const [district, code, name, section] of places) {
    if (districts.length && !districts.includes(district)) continue;
    if (code && !code.startsWith("UNMAPPED-")) names.set(code, name || code);
    if (!localities.length || localities.includes(code)) sections.set(section, name);
  }
  return {
    localities: new Map([...names].sort((a, b) => a[1].localeCompare(b[1], "cs"))),
    sections: new Map([...sections].sort((a, b) => a[0].localeCompare(b[0], "cs"))),
  };
}

export function changeSelection(filters, key, values, places) {
  const next = { ...filters, [key]: values };
  if (key === "districts") {
    const choices = placeChoices(places, values, []);
    next.localities = filters.localities.filter((code) => choices.localities.has(code));
  }
  if (key === "districts" || key === "localities") {
    const choices = placeChoices(places, next.districts, next.localities);
    next.sections = filters.sections.filter((code) => choices.sections.has(code));
  }
  return next;
}
