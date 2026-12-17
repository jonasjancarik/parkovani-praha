import { useEffect, useMemo, useState } from "react";
import { IconArrowRight, IconSearch } from "@tabler/icons-react";

import { addressStateToSearch } from "./addressState.js";
import { formatMonth, materializeMonthlyRows } from "./chartData.js";
import { EChart } from "./EChart.jsx";
import { ErrorState, LoadingState } from "./ExplorerStates.jsx";
import {
  districtName,
  formatMonthGenitive,
  formatNumber,
  formatPercent,
  formatRatio,
  isoToCzech,
  ratioFormat,
} from "./format.js";
import { useJson, useMediaQuery } from "./hooks.js";
import { Masthead } from "./Masthead.jsx";
import {
  biggestChanges,
  districtLocative,
  explorerHref,
  formatPercentChange,
  formatRatioChange,
  longRunTrend,
  mergeSmallGroups,
  ratioChangeClause,
  shareOf,
} from "./overviewState.js";

const SLATE = "#667386";
// Red and slate stay reserved for permits and for permits per space, so breakdowns use other hues.
const PARKER_COLORS = ["#114f50", "#9a684f", "#8a866c", "#b48b87", "#5d8a8b", "#c2a878"];
const PERIOD_LABELS = { den: "Ve dne", noc: "V noci" };
const TREND_HEADINGS = {
  up: "Na jedno místo připadá čím dál víc oprávnění",
  down: "Na jedno místo připadá čím dál méně oprávnění",
  flat: "Na jedno místo připadá zhruba stejně oprávnění jako dřív",
};

function ratioChartOption(series, compact, reduceMotion) {
  const rows = materializeMonthlyRows(series, ["permits_per_space"]);
  const values = series.map((row) => row.permits_per_space);
  const axisText = { color: "#73736f", fontFamily: "Inter, sans-serif", fontSize: 12 };
  const pointValue = (value) => (Array.isArray(value) ? value[1] : value);
  return {
    animationDuration: reduceMotion ? 0 : 650,
    grid: { left: 46, right: compact ? 14 : 64, top: 18, bottom: 34 },
    tooltip: {
      trigger: "axis",
      backgroundColor: "#fffdf8",
      borderColor: "#d9d4ca",
      textStyle: { color: "#26251f", fontFamily: "Inter, sans-serif" },
      valueFormatter: (value) => formatRatio(pointValue(value)),
    },
    xAxis: {
      type: "time",
      boundaryGap: false,
      axisLine: { lineStyle: { color: "#aaa59a" } },
      axisTick: { show: false },
      axisLabel: { ...axisText, formatter: "{yyyy}", hideOverlap: true },
      axisPointer: { label: { formatter: ({ value }) => formatMonth(value) } },
    },
    yAxis: {
      type: "value",
      // The ratio moves within a few tenths, so the scale follows the data instead of starting at zero.
      min: Math.floor(Math.min(...values) * 10 - 0.5) / 10,
      max: Math.ceil(Math.max(...values) * 10 + 0.5) / 10,
      interval: 0.1,
      axisLabel: { ...axisText, formatter: (value) => ratioFormat.format(value) },
      splitLine: { lineStyle: { color: "#e5e0d7", type: "dashed" } },
    },
    series: [{
      name: "Oprávnění na místo",
      type: "line",
      showSymbol: false,
      connectNulls: false,
      data: rows.map((row) => [row.date, row.permits_per_space]),
      lineStyle: { color: SLATE, width: 2.4 },
      itemStyle: { color: SLATE },
      endLabel: {
        show: !compact,
        formatter: (params) => formatRatio(pointValue(params.value)),
        color: SLATE,
        fontFamily: "Newsreader, Georgia, serif",
        fontSize: 17,
      },
    }],
  };
}

function Figures({ city }) {
  const sinceLastYear = city.compared_with ? "za rok" : "";
  return (
    <dl className="overview-figures">
      <div className="permits">
        <dt>Parkovací oprávnění</dt>
        <dd>
          <strong>{formatNumber(city.permits)}</strong>
          {city.permits_change != null ? <small>{formatPercentChange(city.permits_change)} {sinceLastYear}</small> : null}
        </dd>
      </div>
      <div className="spaces">
        <dt>Parkovací místa</dt>
        <dd>
          <strong>{formatNumber(city.spaces)}</strong>
          {city.spaces_change != null ? <small>{formatPercentChange(city.spaces_change)} {sinceLastYear}</small> : null}
        </dd>
      </div>
      <div className="ratio">
        <dt>Oprávnění na jedno místo</dt>
        <dd>
          <strong>{formatRatio(city.permits_per_space)}</strong>
          {city.permits_per_space_year_ago != null ? <small>před rokem {formatRatio(city.permits_per_space_year_ago)}</small> : null}
        </dd>
      </div>
    </dl>
  );
}

function TrendSection({ overview }) {
  const compact = useMediaQuery("(max-width: 760px)");
  const reduceMotion = useMediaQuery("(prefers-reduced-motion: reduce)");
  const option = useMemo(
    () => ratioChartOption(overview.trend.series, compact, reduceMotion),
    [overview.trend.series, compact, reduceMotion],
  );
  const { city, trend: { series, zones, spaces, share_of_spaces: share } } = overview;
  const since = formatMonthGenitive(series[0].date);
  const trend = longRunTrend(series);
  const first = series[0].permits_per_space;
  const last = series.at(-1).permits_per_space;
  return (
    <section className="overview-section" aria-labelledby="trend-heading">
      <div className="overview-text">
        <h2 id="trend-heading">{TREND_HEADINGS[trend] ?? "Kolik oprávnění připadá na jedno místo"}</h2>
        <p>
          Od {since} počet oprávnění na místo ve stejných {formatNumber(zones)} úsecích
          {" "}{ratioChangeClause(first, last)}. V celé Praze dnes připadá na místo
          {" "}{formatRatio(city.permits_per_space)} oprávnění.
        </p>
        <p>
          Aby rozšiřování zón nezkreslilo vývoj, graf sleduje jen úseky s místy v každém
          dostupném měsíci. Mají {formatNumber(spaces)} míst
          {share != null ? `, tedy ${formatPercent(share)} dnešní kapacity` : ""}.
          Mezery v čáře označují chybějící údaje.
        </p>
        <a
          className="overview-link"
          href={explorerHref({ metric: "pressure", start: `${series[0].date.slice(0, 7)}-01`, sameZones: true })}
        >
          Prozkoumat vývoj podrobně <IconArrowRight size={15} stroke={1.7} aria-hidden="true" />
        </a>
      </div>
      <EChart
        option={option}
        className="overview-chart"
        ariaLabel={`Vývoj počtu parkovacích oprávnění na jedno místo od ${since} v úsecích, které existují celou dobu`}
      />
    </section>
  );
}

function DistrictSection({ overview }) {
  const { districts } = overview;
  const highest = districts[0];
  const lowest = districts.at(-1);
  const { rise, fall } = biggestChanges(districts);
  const longest = Math.max(...districts.map((row) => row.permits_per_space), 0);
  return (
    <section className="overview-section" aria-labelledby="districts-heading">
      <div className="overview-text">
        <h2 id="districts-heading">Oprávnění na místo podle městské části</h2>
        <p>
          Nejvíc oprávnění na jedno místo je v {districtLocative(highest.district)} ({formatRatio(highest.permits_per_space)}),
          nejméně v {districtLocative(lowest.district)} ({formatRatio(lowest.permits_per_space)}).
        </p>
        {rise || fall ? (
          <p>
            {rise ? `Za poslední rok poměr nejvíc vzrostl v ${districtLocative(rise.district)} (${formatRatioChange(rise.ratio_change)})` : null}
            {rise && fall ? " a nejvíc klesl " : null}
            {!rise && fall ? "Za poslední rok poměr nejvíc klesl " : null}
            {fall ? `v ${districtLocative(fall.district)} (${formatRatioChange(fall.ratio_change)})` : null}.
          </p>
        ) : null}
        <p>Kliknutím na městskou část otevřete její podrobný vývoj.</p>
      </div>
      <div className="overview-table-wrap">
        <table className="district-table overview-districts">
          <caption className="sr-only">Městské části seřazené podle počtu oprávnění na jedno parkovací místo</caption>
          <thead>
            <tr>
              <th scope="col">Městská část</th>
              <td aria-hidden="true" />
              <th scope="col">Oprávnění na místo</th>
              <th scope="col">Změna za rok</th>
              <th scope="col">Oprávnění</th>
              <th scope="col">Parkovací místa</th>
            </tr>
          </thead>
          <tbody>
            {districts.map((row) => (
              <tr key={row.district}>
                <th scope="row"><a href={explorerHref({ district: row.district })}>{districtName(row.district)}</a></th>
                <td className="district-bar" aria-hidden="true">
                  <span style={{ width: `${longest ? (row.permits_per_space / longest) * 100 : 0}%` }} />
                </td>
                <td className="district-ratio">{formatRatio(row.permits_per_space)}</td>
                <td>{formatRatioChange(row.ratio_change)}</td>
                <td>{formatNumber(row.permits)}</td>
                <td>{formatNumber(row.spaces)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <p className="data-note">
          Údaje za {formatMonth(overview.latest_date)}. Městské části, které mají v zónách méně
          než {formatNumber(overview.min_ranked_spaces)} parkovacích míst, v tabulce nejsou.
        </p>
      </div>
    </section>
  );
}

// Labels on the lighter tiles are dark so that they stay readable.
const LIGHT_TILES = new Set(["#b48b87", "#c2a878"]);

function parkerTreemapOption(period, other, colorOf, reduceMotion, compact) {
  const otherLabel = other ? PERIOD_LABELS[other.period]?.toLowerCase() : null;
  return {
    animationDurationUpdate: reduceMotion ? 0 : 700,
    tooltip: {
      backgroundColor: "#fffdf8",
      borderColor: "#d9d4ca",
      textStyle: { color: "#26251f", fontFamily: "Inter, sans-serif", fontSize: 13 },
      formatter: ({ data }) => {
        // The treemap's root, hovered between the tiles, is not a group.
        if (!data?.parts) return "";
        const lines = [
          `<strong>${data.name}</strong>`,
          `${formatPercent(data.share)} zaparkovaných aut, přibližně ${formatNumber(data.cars)} aut`,
        ];
        if (data.parts.length > 1) {
          const parts = data.parts.map((part) => part.toLowerCase());
          lines.push(`Patří sem ${parts.slice(0, -1).join(", ")} a ${parts.at(-1)}`);
        }
        const otherShare = other?.groups.find((group) => group.series === data.name)?.share;
        if (otherShare != null) lines.push(`<span style="color:#74716a">${otherLabel}: ${formatPercent(otherShare)}</span>`);
        return lines.join("<br>");
      },
    },
    series: [{
      type: "treemap",
      left: 0,
      right: 0,
      top: 0,
      bottom: 0,
      roam: false,
      nodeClick: false,
      breadcrumb: { show: false },
      sort: "desc",
      itemStyle: { borderColor: "#f7f4ed", borderWidth: 3, gapWidth: 3 },
      emphasis: { itemStyle: { borderColor: "#24231f" } },
      label: {
        show: true,
        position: "insideTopLeft",
        padding: [10, 12],
        formatter: ({ data }) => `{share|${formatPercent(data.share)}}\n{name|${data.name}}`,
        rich: {
          share: { fontFamily: "Newsreader, Georgia, serif", fontSize: compact ? 24 : 30, lineHeight: compact ? 28 : 34 },
          name: { fontFamily: "Inter, sans-serif", fontSize: 13, lineHeight: 18 },
        },
      },
      data: period.groups.map((group) => ({
        id: group.series,
        name: group.series,
        value: group.share,
        share: group.share,
        cars: group.value,
        parts: group.parts,
        itemStyle: { color: colorOf(group.series) },
        label: {
          color: LIGHT_TILES.has(colorOf(group.series)) ? "#24231f" : "#fffdf8",
          // The adjacent table labels small tiles at every screen size.
          show: group.share >= (compact ? 0.15 : 0.08),
        },
      })),
    }],
  };
}

const occupancyPercent = new Intl.NumberFormat("cs-CZ", {
  style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1,
});

function ParkerSection({ parkers }) {
  const [day, night] = parkers;
  const hasGroups = parkers.every((row) => row.groups.length > 0);
  return (
    <section className="overview-section" aria-labelledby="parkers-heading">
      <div className="overview-text">
        <h2 id="parkers-heading">Obsazenost ve dne a v noci</h2>
        <p>
          Ve dne je obsazeno <strong>{occupancyPercent.format(day.occupancy)}</strong> míst,
          v noci <strong>{occupancyPercent.format(night.occupancy)}</strong>.
        </p>
        <p>
          Za {formatMonth(day.date)} srovnáváme stejných {formatNumber(day.zones)} úseků
          s {formatNumber(day.spaces)} místy. Započítáváme jen úseky s denním i nočním
          měřením a stejným počtem míst.
        </p>
        {hasGroups ? (
          <p>
            Graf ukazuje podíly mezi zaparkovanými auty. Rezidenti zahrnují i držitele
            sociálních oprávnění, podnikatelé odpovídají abonentům. Mezi ostatní patří
            i carsharing a ekologická oprávnění.
          </p>
        ) : null}
      </div>
      {hasGroups ? <ParkerMix parkers={parkers} /> : null}
    </section>
  );
}

function ParkerMix({ parkers }) {
  const periods = useMemo(() => mergeSmallGroups(parkers), [parkers]);
  const [selected, setSelected] = useState(periods[0].period);
  const reduceMotion = useMediaQuery("(prefers-reduced-motion: reduce)");
  const compact = useMediaQuery("(max-width: 760px)");
  const period = periods.find((row) => row.period === selected) ?? periods[0];
  const other = periods.find((row) => row.period !== period.period);
  const names = useMemo(() => periods[0].groups.map((group) => group.series), [periods]);
  const option = useMemo(
    () => parkerTreemapOption(
      period,
      other,
      (name) => PARKER_COLORS[names.indexOf(name) % PARKER_COLORS.length],
      reduceMotion,
      compact,
    ),
    [period, other, names, reduceMotion, compact],
  );
  return (
      <div className="parker-mix">
        {periods.length > 1 ? (
          <div className="chart-toggle parker-toggle" role="group" aria-label="Část dne">
            {periods.map((row) => (
              <button
                key={row.period}
                type="button"
                className={row.period === period.period ? "active" : ""}
                aria-pressed={row.period === period.period}
                onClick={() => setSelected(row.period)}
              >
                {PERIOD_LABELS[row.period] ?? row.period}
              </button>
            ))}
          </div>
        ) : null}
        <div className="parker-body">
        <EChart
          option={option}
          className="parker-treemap"
          ariaLabel={`Komu patří zaparkovaná auta, ${PERIOD_LABELS[period.period]?.toLowerCase() ?? period.period}`}
        />
        {/* Small tiles have no room for their names, so the table doubles as the legend. */}
        <table className="parker-table">
          <caption className="sr-only">Podíl zaparkovaných aut podle toho, komu patří</caption>
          <thead>
            <tr>
              <th scope="col">Kdo parkuje</th>
              {periods.map((row) => (
                <th key={row.period} scope="col" className={row.period === period.period ? "is-selected" : ""}>
                  {PERIOD_LABELS[row.period] ?? row.period}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {names.map((name) => (
              <tr key={name}>
                <th scope="row">
                  <i style={{ background: PARKER_COLORS[names.indexOf(name) % PARKER_COLORS.length] }} aria-hidden="true" />
                  {name}
                </th>
                {periods.map((row) => (
                  <td key={row.period} className={row.period === period.period ? "is-selected" : ""}>
                    {formatPercent(shareOf(row, name))}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        </div>
      </div>
  );
}

function AddressSection() {
  const options = useJson("/api/address/options");
  const [query, setQuery] = useState("");
  const [search, setSearch] = useState({ loading: false, error: "" });
  const searchAvailable = Boolean(options.data?.search_available);

  const submit = async (event) => {
    event.preventDefault();
    const text = query.trim();
    if (text.length < 3) {
      setSearch({ loading: false, error: "Zadejte ulici a číslo domu, například Štefánikova 12." });
      return;
    }
    setSearch({ loading: true, error: "" });
    try {
      const response = await fetch(`/api/address/search?${new URLSearchParams({ q: text })}`);
      if (response.status === 404) {
        setSearch({ loading: false, error: "Tuhle adresu jsme v Praze nenašli. Zkuste přidat číslo domu nebo čtvrť, případně vyberte místo na mapě." });
        return;
      }
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const point = await response.json();
      window.location.assign(`./?${addressStateToSearch({ point, label: point.label }, {})}`);
    } catch {
      setSearch({ loading: false, error: "Adresu se nepodařilo vyhledat. Zkuste to znovu, nebo vyberte místo na mapě." });
    }
  };

  return (
    <section className="overview-section" aria-labelledby="address-heading">
      <div className="overview-text">
        <h2 id="address-heading">A co u vás?</h2>
        <p>
          Pro kteroukoli adresu ukážeme, kolik parkovacích míst a oprávnění je
          v docházkové vzdálenosti a jak bývají místa obsazená.
        </p>
      </div>
      <div className="overview-address">
        {searchAvailable ? (
          <form onSubmit={submit}>
            <label className="filter-label" htmlFor="overview-address">Adresa v Praze</label>
            <div className="address-input">
              <input
                id="overview-address"
                type="search"
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="Například Štefánikova 12"
                autoComplete="street-address"
              />
              <button type="submit" className="primary-action" disabled={search.loading}>
                <IconSearch size={16} stroke={1.7} aria-hidden="true" />
                {search.loading ? "Hledám…" : "Zobrazit okolí"}
              </button>
            </div>
            {search.error ? <p className="address-error" role="alert">{search.error}</p> : null}
          </form>
        ) : null}
        <a className="overview-link" href="./?page=address">
          {searchAvailable ? "Nebo vyberte místo na mapě" : "Vybrat místo na mapě"}
          <IconArrowRight size={15} stroke={1.7} aria-hidden="true" />
        </a>
      </div>
    </section>
  );
}

function DataSection({ latestDate, downloadedOn }) {
  return (
    <section className="overview-section" aria-labelledby="data-heading">
      <div className="overview-text">
        <h2 id="data-heading">O datech</h2>
      </div>
      <div className="overview-prose">
        <p>
          Data poskytuje Technická správa komunikací přes svůj{" "}
          <a href="https://zps.tsk-praha.cz/">portál zón placeného stání</a>.{" "}
          {downloadedOn
            ? `Náš poslední export z portálu je z ${isoToCzech(downloadedOn)}, nejnovější měsíc v datech je ${formatMonth(latestDate)}.`
            : `Nejnovější měsíc v datech je ${formatMonth(latestDate)}.`}
        </p>
        <p>
          Oprávnění na jedno místo říká, kolik platných parkovacích oprávnění připadá na jedno
          parkovací místo v zónách. Hodnota nad 1 znamená, že oprávnění je víc než míst.
          Neznamená to, že se auta nevejdou, protože všechna neparkují ve stejnou chvíli,
          ale čím je číslo vyšší, tím hůř se místo hledá.
        </p>
        <p>
          Do počtů se nezapočítávají oprávnění budov dál než 500 m od nejbližšího úseku zóny
          (asi 2 %) a souhrnné záznamy bez konkrétního místa, zejména ekologická oprávnění
          vedená na jedné adrese. Součty jsou proto nižší než ve zdrojových datech TSK.
        </p>
      </div>
    </section>
  );
}

export function OverviewPage() {
  const request = useJson("/api/overview");
  const overview = request.data;
  const ready = Boolean(overview?.city);

  useEffect(() => {
    document.title = "Parkování Praha";
  }, []);

  return (
    <div className="app-shell">
      <a className="skip-link" href="#overview">Přejít k přehledu</a>
      <Masthead page="overview" dataDate={overview?.latest_date} />

      <main id="overview" className="overview">
        <section className="explorer-head overview-head">
          <div className="explorer-title">
            <h1>Parkování v pražských zónách</h1>
            {ready ? (
              <p className="subtitle">
                {formatMonth(overview.latest_date)} · Počet oprávnění na místo neříká, kolik aut právě parkuje.
              </p>
            ) : null}
          </div>
        </section>

        {request.loading && !overview ? <LoadingState /> : null}
        {request.error ? <ErrorState hasData={ready} onRetry={request.retry} /> : null}
        {overview && !ready ? (
          <p className="explainer" role="status">Data o parkovacích oprávněních teď nejsou k dispozici.</p>
        ) : null}
        {ready ? (
          <>
            <Figures city={overview.city} />
            {overview.trend ? <TrendSection overview={overview} /> : null}
            {overview.districts.length > 0 ? <DistrictSection overview={overview} /> : null}
            {overview.parkers.length === 2 ? <ParkerSection parkers={overview.parkers} /> : null}
            <AddressSection />
            <DataSection latestDate={overview.latest_date} downloadedOn={overview.downloaded_on} />
          </>
        ) : null}
      </main>
    </div>
  );
}
