import { useTheme } from "./Theme.jsx";
import { useEffect, useRef, useState } from "react";
import { IconArrowLeft, IconX } from "@tabler/icons-react";
import L from "leaflet";
import { addStreetTiles } from "./ZoneMap.jsx";
import { formatMonth } from "./chartData.js";
import { formatNumber, formatRatio, ZONE_LABELS } from "./format.js";
import { useJson } from "./hooks.js";
import "./parkingMap.css";

function SectionMap({ area, section, onSelect }) {
  const { colors } = useTheme();
  const ref = useRef(null);
  useEffect(() => {
    const map = L.map(ref.current, { scrollWheelZoom: false, maxZoom: 19 });
    addStreetTiles(map);
    const layers = L.featureGroup().addTo(map);
    if (area?.boundary) {
      L.geoJSON(area.boundary, {
        interactive: false,
        style: { color: colors.teal, weight: 2, fillOpacity: 0.06, dashArray: "6 4" },
      }).addTo(layers);
    }
    let focus;
    for (const zone of area?.sections ?? [section]) {
      if (!zone.geometry) continue;
      const active = section?.code === zone.code;
      const layer = L.geoJSON(zone.geometry, {
        style: {
          color: active ? colors.ink : colors.sections[zone.zone_type] ?? colors.sections.OST,
          weight: active ? 3 : 1.5, fillColor: colors.sections[zone.zone_type] ?? colors.sections.OST,
          fillOpacity: active ? 0.6 : 0.5,
        },
      }).addTo(layers);
      const label = document.createElement("span");
      label.textContent = zone.code;
      layer.bindTooltip(label, { sticky: true });
      if (area) layer.on("click", () => onSelect(zone));
      if (active) focus = layer;
    }
    focus?.bringToFront();
    const bounds = (focus ?? layers).getBounds();
    const fit = () => {
      map.invalidateSize();
      map.fitBounds(bounds, { padding: [30, 30], maxZoom: focus ? 19 : 17, animate: false });
    };
    fit();
    const observer = new ResizeObserver(fit);
    observer.observe(ref.current);
    return () => { observer.disconnect(); map.remove(); };
  }, [area, section, onSelect, colors]);
  return <div ref={ref} className="zone-map detail-map" aria-label="Mapa parkovacích úseků" />;
}

export function ParkingMapDialog({ target, onClose }) {
  const { colors } = useTheme();
  const dialog = useRef(null);
  const [section, setSection] = useState(target.section ?? null);
  const params = new URLSearchParams(target.query);
  if (target.date) params.set("at", target.date);
  params.delete("cast_dne");
  const request = useJson(target.section ? null : `/api/localities/${encodeURIComponent(target.code)}?${params}`);
  const area = request.data;
  const detail = section ?? area;
  const date = section?.date ?? area?.date;
  const kinds = new Set((area?.sections ?? []).filter((row) => row.geometry).map((row) => row.zone_type));
  const missing = area?.sections.filter((row) => !row.geometry).length;
  useEffect(() => {
    const node = dialog.current;
    node.showModal();
    return () => node.close();
  }, []);
  return (
    <dialog
      ref={dialog} className="parking-dialog" aria-labelledby="map-title"
      onCancel={(event) => { event.preventDefault(); onClose(); }}
      onClick={(event) => { if (event.target === event.currentTarget) onClose(); }}
    >
      <div className="parking-dialog-body">
        <header>
          <div>
            {section && area ? (
              <button type="button" className="map-return" onClick={() => setSection(null)}>
                <IconArrowLeft size={16} /> {area.name}
              </button>
            ) : null}
            <h2 id="map-title">{section ? `Úsek ${section.code}` : target.name}</h2>
            <p>{[section?.locality, section && ZONE_LABELS[section.zone_type], date && formatMonth(date)].filter(Boolean).join(" · ")}</p>
          </div>
          <button type="button" className="map-close" aria-label="Zavřít mapu" onClick={onClose}><IconX size={22} /></button>
        </header>
        {request.loading ? <p role="status">Načítám mapu…</p> : null}
        {request.error ? (
          <p role="alert">Mapu se nepodařilo načíst. <button className="text-action" onClick={request.retry}>Zkusit znovu</button></p>
        ) : null}
        {detail ? (
          <>
            <dl className="map-figures">
              <div><dt>Místa</dt><dd>{formatNumber(detail.spaces)}</dd></div>
              <div><dt>Oprávnění</dt><dd>{formatNumber(detail.permits)}</dd></div>
              <div><dt>Na místo</dt><dd>{formatRatio(detail.spaces && detail.permits != null ? detail.permits / detail.spaces : null)}</dd></div>
            </dl>
            {area && !section ? (
              <div className="map-key">
                {Object.entries(colors.sections).filter(([key]) => kinds.has(key)).map(([key, color]) => (
                  <span key={key}><i style={{ background: color }} />{ZONE_LABELS[key]}</span>
                ))}
                <label>Úsek
                  <select value="" onChange={(e) => setSection(area.sections.find((z) => z.code === e.target.value) ?? null)}>
                    <option value="">Vybrat úsek</option>
                    {area.sections.map((zone) => <option key={zone.code} value={zone.code}>{zone.code}</option>)}
                  </select>
                </label>
              </div>
            ) : null}
            {section && !section.geometry ? <p>Tvar tohoto úseku není k dispozici.</p> : (
              <SectionMap area={area} section={section} onSelect={setSection} />
            )}
            {area ? <footer>
              {!section ? "Přerušovaná čára vyznačuje hranici lokality. " : ""}
              {area.date !== area.geometry_date ? "Mapa ukazuje současné tvary úseků. " : ""}
              {missing > 0 && !section ? `Počet úseků bez zákresu: ${missing}. ` : ""}
              Hranice ZSJ © ČÚZK, RÚIAN
            </footer> : null}
          </>
        ) : null}
      </div>
    </dialog>
  );
}
