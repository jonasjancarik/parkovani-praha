import { IconCalendar, IconMoon, IconSun, IconDeviceDesktop } from "@tabler/icons-react";

import { useTheme } from "./Theme.jsx";
import { isoToCzech } from "./format.js";

const PAGES = [
  { id: "explorer", label: "Vývoj a srovnání", href: "./?page=explorer" },
  { id: "address", label: "Okolí adresy", href: "./?page=address" },
];

export function Masthead({ page, dataDate }) {
  const { mode, chooseMode } = useTheme();
  const Icon = { system: IconDeviceDesktop, light: IconSun, dark: IconMoon }[mode];
  return (
    <header className="masthead">
      <a className="brand" href="./" aria-current={page === "overview" ? "page" : undefined}>Parkování Praha</a>
      <nav aria-label="Hlavní navigace">
        {PAGES.map((item) => (
          <a
            key={item.id}
            href={item.href}
            className={item.id === page ? "active" : ""}
            aria-current={item.id === page ? "page" : undefined}
          >
            {item.label}
          </a>
        ))}
      </nav>
      <div className="masthead-tools">
        <span className="data-date">Data k {isoToCzech(dataDate)} <IconCalendar size={17} stroke={1.5} /></span>
        <label className="theme-picker" title="Barevný režim">
          <Icon size={18} stroke={1.6} aria-hidden="true" />
          <select aria-label="Barevný režim" value={mode} onChange={(event) => chooseMode(event.target.value)}>
            <option value="system">Podle systému</option>
            <option value="light">Světlý</option>
            <option value="dark">Tmavý</option>
          </select>
        </label>
      </div>
    </header>
  );
}
