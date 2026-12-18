import { createContext, useContext, useEffect, useLayoutEffect, useState } from "react";

const system = window.matchMedia("(prefers-color-scheme: dark)");
const Theme = createContext(null);

function palette(dark) {
  // Keep the breakdown colours distinct from permits (red) and pressure (slate).
  const groups = dark
    ? ["#72d5c6", "#efae78", "#bfcb83", "#dfa3bd", "#80bfdf", "#f2d18a", "#c3a9ed", "#94ce91"]
    : ["#114f50", "#9a684f", "#8a866c", "#b48b87", "#5d8a8b", "#c2a878", "#725d78", "#647747"];
  const [teal, clay, olive, rose, blue, sand, plum, green] = groups;
  return {
    dark, groups, teal,
    red: dark ? "#ff8176" : "#e33b32",
    slate: dark ? "#aec3e5" : "#667386",
    quiet: dark ? "#757e80" : "#bdb6aa",
    empty: dark ? "#929790" : "#cfc8bb",
    ink: dark ? "#f2efe6" : "#24231f",
    paper: dark ? "#191c1c" : "#f7f4ed",
    muted: dark ? "#b6bab5" : "#706e67",
    surface: dark ? "#272c2c" : "#fffdf8",
    border: dark ? "#525957" : "#d9d4ca",
    grid: dark ? "#393f3e" : "#e4dfd5",
    axis: dark ? "#727a78" : "#aaa59a",
    zones: { RES: teal, MIX: clay, VIS: olive, OST: rose },
    parkers: {
      Rezidenti: teal, Sociální: blue, "Platící návštěvníci": clay,
      "Neplatící návštěvníci": plum, "Přenosná oprávnění": green,
      Podnikatelé: olive, Vlastníci: sand, Ostatní: rose,
    },
    tileText: (fill) => dark || [rose, sand, olive, blue].includes(fill) ? "#151818" : "#fffdf8",
    sections: dark
      ? { RES: "#79baff", MIX: "#d8a0f1", VIS: "#ffb15e", OST: "#b3d2ae" }
      : { RES: "#2666ac", MIX: "#81499e", VIS: "#c66512", OST: "#536653" },
  };
}

const palettes = { light: palette(false), dark: palette(true) };

export function ThemeProvider({ children }) {
  const [mode, setMode] = useState(document.documentElement.dataset.mode);
  const [systemDark, setSystemDark] = useState(system.matches);
  const colors = palettes[mode] ?? palettes[systemDark ? "dark" : "light"];

  useEffect(() => {
    const update = () => setSystemDark(system.matches);
    system.addEventListener("change", update);
    update();
    return () => system.removeEventListener("change", update);
  }, []);

  useLayoutEffect(() => {
    document.documentElement.dataset.theme = colors.dark ? "dark" : "light";
    document.querySelector('meta[name="theme-color"]').content = colors.paper;
  }, [colors]);

  function chooseMode(value) {
    setMode(value);
    try {
      localStorage.setItem("parking-theme", value);
    } catch { /* The choice still applies while this page is open. */ }
  }

  return <Theme.Provider value={{ mode, chooseMode, colors }}>{children}</Theme.Provider>;
}

export const useTheme = () => useContext(Theme);
