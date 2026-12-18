import { useEffect, useRef, useState } from "react";
import L from "leaflet";
import { addStreetTiles } from "./ZoneMap.jsx";
import { useJson } from "./hooks.js";

const MODES = { localities: "Lokality (ZSJ)", sections: "Parkovací úseky" };

function PlaceLayer({ shapes, choices, selected, onSelect, sections }) {
  const container = useRef(null);
  const mapRef = useRef(null);
  const layers = useRef(new Map());
  const handleSelect = useRef(onSelect);
  useEffect(() => { handleSelect.current = onSelect; }, [onSelect]);

  useEffect(() => {
    const map = L.map(container.current, { preferCanvas: true, scrollWheelZoom: false, maxZoom: 19 });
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
      layer.setStyle({
        color: active ? "#114f50" : "#726950",
        weight: active ? 2.5 : sections ? 1.6 : 1,
        fillOpacity: active ? 0.55 : sections ? 0.32 : 0.12,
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
  }, [scope, selected, choices, sections, shapes]);

  return <div ref={container} className="zone-map explorer-map" aria-label="Mapa pro výběr území" />;
}

export function ExplorerMap({ choices, filters, onChange }) {
  const [mode, setMode] = useState(filters.sections.length ? "sections" : "localities");

  const selected = filters[mode];
  const options = choices[mode];
  const toggle = (code) => onChange(mode, selected.includes(code)
    ? selected.filter((item) => item !== code) : [...selected, code]);
  return (
    <section className="map-selection">
      <div className="chart-toggle" role="group" aria-label="Co vybrat na mapě">
        {Object.entries(MODES).map(([key, label]) => (
          <button key={key} type="button" aria-pressed={mode === key}
            className={mode === key ? "active" : ""} onClick={() => setMode(key)}>{label}</button>
        ))}
      </div>
      <p>Kliknutím přidáte nebo odeberete {mode === "sections" ? "úsek" : "lokalitu"}. Výběr platí i pro grafy a tabulku.</p>
      {selected.length > 0 && <div className="map-picked">
        {selected.map((code) => <button key={code} type="button" onClick={() => toggle(code)}>
          {mode === "sections" ? code : options.get(code) ?? code} ×
        </button>)}
      </div>}
      <MapContent key={mode} mode={mode} options={options} selected={selected} toggle={toggle} />
    </section>
  );
}

function MapContent({ mode, options, selected, toggle }) {
  const request = useJson("/api/explorer/map/" + mode);
  const missing = request.data && [...options.keys()].filter((code) => !request.data[code]).length;
  return request.error ? <p role="alert">Mapu nelze načíst. <button className="text-action" onClick={request.retry}>Zkusit znovu</button></p>
        : request.loading || !request.data ? <p role="status">Načítám mapu…</p>
        : <>
          <PlaceLayer shapes={request.data} choices={options} selected={selected}
            onSelect={toggle} sections={mode === "sections"} />
          <p>Mapa ukazuje dostupné oblasti pro výběr. Používá současné hranice i pro starší období.
            {missing > 0 && <> Bez zákresu: {missing}. Vybrat je můžete ve filtrech.</>}</p>
        </>;
}
