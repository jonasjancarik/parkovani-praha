import { useTheme } from "./Theme.jsx";
import { useEffect, useRef } from "react";
import L from "leaflet";
import { addStreetTiles } from "./ZoneMap.jsx";
import { queryFor } from "./explorerState.js";
import { formatMonth } from "./chartData.js";
import { MAP_METRICS, mapPalette, metricColor } from "./mapMetrics.js";
import { useJson } from "./hooks.js";

const MODES = { localities: "Lokality (ZSJ)", sections: "Parkovací úseky" };

function PlaceLayer({ shapes, choices, selected, onSelect, sections, values, metricKey }) {
  const { colors } = useTheme();
  const container = useRef(null);
  const mapRef = useRef(null);
  const layers = useRef(new Map());
  const handleSelect = useRef(onSelect);
  useEffect(() => { handleSelect.current = onSelect; }, [onSelect]);

  useEffect(() => {
    const map = L.map(container.current, { preferCanvas: true, scrollWheelZoom: true, maxZoom: 19 });
    mapRef.current = map;
    addStreetTiles(map);
    map.setView([50.0755, 14.4378], 12);
    const observer = new ResizeObserver(() => map.invalidateSize());
    observer.observe(container.current);
    return () => { observer.disconnect(); map.remove(); };
  }, []);

  useEffect(() => {
    const map = mapRef.current;
    const group = L.featureGroup().addTo(map);
    const visible = new Map();
    for (const [code, name] of choices) {
      if (!shapes[code]) continue;
      const label = document.createElement("span");
      label.textContent = (sections ? [code, name] : [name, code]).filter(Boolean).join(" · ");
      const layer = L.geoJSON(shapes[code]).addTo(group);
      layer.bindTooltip(label, { sticky: true });
      layer.on("click", () => handleSelect.current(code));
      visible.set(code, layer);
    }
    layers.current = visible;
    return () => group.remove();
  }, [choices, shapes, sections]);

  const scope = JSON.stringify([...choices.keys()]);
  const lastScope = useRef(null);
  useEffect(() => {
    const bounds = L.latLngBounds([]);
    const focus = L.latLngBounds([]);
    const map = mapRef.current;
    for (const [code, layer] of layers.current) {
      const active = selected.includes(code);
      const metric = MAP_METRICS[metricKey];
      const value = values?.[code]?.[metricKey];
      const fill = metric.breaks ? metricColor(metric, value, colors.dark) : null;
      const label = layer.getTooltip().getContent();
      const name = choices.get(code);
      const place = (sections ? [code, name] : [name, code]).filter(Boolean).join(" · ");
      label.textContent = metric.breaks
        ? place + " · " + metric.label + ": " + (value == null ? "Bez dat" : metric.format(value))
        : place;
      const outline = colors.dark ? "#aaa998" : "#726950";
      layer.setStyle({
        color: active ? colors.ink : fill && sections ? fill : outline,
        fillColor: fill ?? (active ? colors.teal : outline),
        weight: active ? 3 : sections ? 1.8 : 1,
        fillOpacity: fill ? 0.8 : active ? 0.55 : sections ? 0.32 : 0.12,
      });
      bounds.extend(layer.getBounds());
      if (active) {
        layer.bringToFront();
        focus.extend(layer.getBounds());
      }
    }
    // Leave the zoom alone when adding neighbours within the current viewport.
    const target = focus.isValid() ? focus : bounds;
    if (target.isValid() && (lastScope.current !== scope ||
        (focus.isValid() && !map.getBounds().contains(focus)))) {
      map.fitBounds(target, { padding: [20, 20], maxZoom: sections ? 18 : 16, animate: false });
    }
    lastScope.current = scope;
  }, [scope, selected, choices, sections, shapes, values, metricKey, colors]);

  return <div ref={container} className="zone-map explorer-map" aria-label="Mapa pro výběr území" />;
}

export function ExplorerMap({ choices, filters, onChange, settings, onSettings }) {
  const { colors } = useTheme();
  const palette = mapPalette(colors.dark);
  const { layer: mode, metric: metricKey } = settings;
  const metric = MAP_METRICS[metricKey];
  const query = queryFor({ ...filters, sections: [], localities: [] });
  const result = useJson(metric.breaks ? "/api/explorer/map/metrics?" + query : null);
  const data = result.loading || result.error ? null : result.data;
  const values = data?.[mode];

  const selected = filters[mode];
  const options = choices[mode];
  const toggle = (code) => onChange(mode, selected.includes(code)
    ? selected.filter((item) => item !== code) : [...selected, code]);
  return (
    <section className="map-selection">
      <div className="map-controls">
      <div className="chart-toggle" role="group" aria-label="Co vybrat na mapě">
        {Object.entries(MODES).map(([key, label]) => (
          <button key={key} type="button" aria-pressed={mode === key}
            className={mode === key ? "active" : ""} onClick={() => onSettings({ ...settings, layer: key })}>{label}</button>
        ))}
      </div>
      <label>Obarvit podle
        <select value={metricKey} onChange={(event) => onSettings({ ...settings, metric: event.target.value })}>
          {Object.entries(MAP_METRICS).map(([key, item]) => <option key={key} value={key}>{item.label}</option>)}
        </select>
      </label>
      </div>
      {metric.breaks && <div className="map-scale" aria-live="polite">
        {result.error ? <p role="alert">Hodnoty se nepodařilo načíst. <button className="text-action" onClick={result.retry}>Zkusit znovu</button></p>
          : !data ? <p>Načítám hodnoty…</p>
          : !data.date ? <p>Pro toto období nejsou dostupná data.</p>
          : <>
            <strong>{formatMonth(data.date)}</strong>
            <div className="map-ramp">
              {palette.ramp.map((color) => <i key={color} style={{ background: color }} />)}
              {metric.breaks.map((limit, index) => <span key={limit} style={{ left: (index + 1) * 20 + "%" }}>{metric.format(limit)}</span>)}
            </div>
            <span><i style={{ background: palette.noData }} />Bez dat</span>
          </>}
      </div>}
      {metricKey === "unpaid" && <p>Podíl aut bez platného oprávnění ze všech zaparkovaných aut.</p>}
      <p>Kliknutím přidáte nebo odeberete {mode === "sections" ? "úsek" : "lokalitu"}. Výběr platí i pro grafy a tabulku.</p>
      {selected.length > 0 && <div className="map-picked">
        {selected.map((code) => <button key={code} type="button" onClick={() => toggle(code)}>
          {mode === "sections" ? code : options.get(code) ?? code}
          {metric.breaks && values && " · " + (values[code]?.[metricKey] == null ? "Bez dat" : metric.format(values[code][metricKey]))} ×
        </button>)}
      </div>}
      <MapContent values={values} metricKey={metricKey} key={mode} mode={mode} options={options} selected={selected} toggle={toggle} />
    </section>
  );
}

function MapContent({ mode, options, selected, toggle, metricKey, values }) {
  const request = useJson("/api/explorer/map/" + mode);
  const missing = request.data && [...options.keys()].filter((code) => !request.data[code]).length;
  return request.error ? <p role="alert">Mapu nelze načíst. <button className="text-action" onClick={request.retry}>Zkusit znovu</button></p>
        : request.loading || !request.data ? <p role="status">Načítám mapu…</p>
        : <>
          <PlaceLayer values={values} metricKey={metricKey} shapes={request.data} choices={options} selected={selected}
            onSelect={toggle} sections={mode === "sections"} />
          <p>Mapa ukazuje dostupné oblasti pro výběr. Používá současné hranice i pro starší období.
            {missing > 0 && <> Bez zákresu: {missing}. Vybrat je můžete ve filtrech.</>}</p>
        </>;
}
