import { useEffect, useMemo, useRef, useState } from "react";
import {
  IconCalendar,
  IconChevronDown,
  IconRefresh,
  IconShare,
} from "@tabler/icons-react";

import { formatMonth, monthsBetween } from "./chartData.js";
import { monthEnd, monthStart } from "./explorerState.js";


const normalize = (text) => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().trim();

export function MultiSelect({ label, values, selected, onChange, display, searchLabel, option = display }) {
  const [search, setSearch] = useState("");
  const [open, setOpen] = useState(false);
  const all = !selected.length || (!searchLabel && selected.length === values.length);
  const results = useMemo(() => {
    if (!searchLabel) return values;
    if (!open) return [];
    const query = normalize(search);
    return [...new Set([...selected, ...values])].filter((value) =>
      normalize(option(value)).includes(query));
  }, [open, values, selected, search, searchLabel, option]);
  const menuRef = useRef(null);
  const selectedValues = useMemo(() => new Set(selected), [selected]);

  useEffect(() => {
    const closeOnOutsidePress = (event) => {
      const menu = menuRef.current;
      if (menu?.open && !menu.contains(event.target)) menu.open = false;
    };
    const closeOnEscape = (event) => {
      const menu = menuRef.current;
      if (event.key !== "Escape" || !menu?.open) return;
      const hadFocus = menu.contains(document.activeElement);
      menu.open = false;
      if (hadFocus) menu.querySelector("summary")?.focus();
    };
    document.addEventListener("pointerdown", closeOnOutsidePress);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsidePress);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, []);
  const toggle = (value) => {
    onChange(
      selectedValues.has(value)
        ? selected.filter((item) => item !== value)
        : [...selected, value],
    );
  };

  return (
    <div className="filter-control">
      <span className="filter-label">{label}</span>
      <details className="multi-select" ref={menuRef} onToggle={(event) => {
        setOpen(event.currentTarget.open);
        setSearch("");
      }}>
        <summary aria-label={`${label}: ${!all ? selected.map((value) => display?.(value) ?? value).join(", ") : "Všechny"}`}>
          <span className="selection-chips">
            {all ? (
              <span className="selection-placeholder">Všechny</span>
            ) : selected.slice(0, 1).map((value) => (
              <span className="chip" key={value}>{display?.(value) ?? value}</span>
            ))}
            {selected.length > 1 && !all ? <span className="chip-overflow">+{selected.length - 1}</span> : null}
          </span>
          <IconChevronDown size={16} stroke={1.8} aria-hidden="true" />
        </summary>
        <div className={searchLabel ? "select-menu place-menu" : "select-menu"}>
          {searchLabel && <input type="search" aria-label={searchLabel} placeholder={searchLabel}
            value={search} onChange={(event) => setSearch(event.target.value)} />}
          <div className="select-menu-actions">
            {!searchLabel && <button type="button" onClick={() => onChange(values)}>Vybrat vše</button>}
            <button type="button" onClick={() => onChange([])}>Zrušit výběr</button>
          </div>
          {searchLabel && !results.length && <p>Výběru nic neodpovídá.</p>}
          {results.map((value) => (
            <label key={value}>
              <input
                type="checkbox"
                checked={selectedValues.has(value)}
                onChange={() => toggle(value)}
              />
              <span>{option?.(value) ?? value}</span>
            </label>
          ))}
        </div>
      </details>
    </div>
  );
}

export function DateRange({ start, end, min, max, onStart, onEnd }) {
  const months = useMemo(() => monthsBetween(min, max), [min, max]);
  const startMonth = start?.slice(0, 7);
  const endMonth = end?.slice(0, 7);
  return (
    <div className="filter-control date-control">
      <span className="filter-label">Období</span>
      <div className="date-fields">
        <IconCalendar size={16} stroke={1.6} aria-hidden="true" />
        <select
          aria-label="Začátek období"
          value={startMonth}
          onChange={(event) => onStart(monthStart(event.target.value))}
        >
          {months.filter((month) => month <= endMonth).map((month) => (
            <option key={month} value={month}>{formatMonth(month)}</option>
          ))}
        </select>
        <span>–</span>
        <select
          aria-label="Konec období"
          value={endMonth}
          onChange={(event) => onEnd(monthEnd(event.target.value))}
        >
          {months.filter((month) => month >= startMonth).map((month) => (
            <option key={month} value={month}>{formatMonth(month)}</option>
          ))}
        </select>
      </div>
    </div>
  );
}

export function ToolbarActions({ loading, hasActiveFilters, shareStatus, onShare, onReset }) {
  return (
    <div className="toolbar-actions">
      <div className="toolbar-buttons">
        <button type="button" className="icon-action" onClick={onShare}>
          <IconShare size={16} stroke={1.7} aria-hidden="true" />
          Kopírovat odkaz
        </button>
        <button type="button" className="icon-action" onClick={onReset} disabled={!hasActiveFilters}>
          <IconRefresh size={16} stroke={1.7} aria-hidden="true" />
          Výchozí filtry
        </button>
      </div>
      <span className={`toolbar-status${loading ? " is-loading" : ""}`} role="status" aria-live="polite">
        {loading ? "Načítám výsledky…" : shareStatus}
      </span>
    </div>
  );
}

export function SameZonesToggle({ checked, onChange }) {
  return (
    <div className="filter-control">
      <span className="filter-label" id="same-zones-label">Výběr úseků</span>
      <label className="same-zones-toggle">
        <input
          type="checkbox"
          checked={checked}
          aria-describedby="same-zones-label"
          onChange={(event) => onChange(event.target.checked)}
        />
        Jen stejné úseky po celé období
      </label>
    </div>
  );
}
