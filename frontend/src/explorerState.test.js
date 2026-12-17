import assert from "node:assert/strict";
import test from "node:test";

import {
  DEFAULT_FILTERS,
  defaultFiltersFor,
  initialStateFromSearch,
  minimumFromSearch,
  queryFor,
  monthEnd,
  monthStart,
  selectionIsAll,
  stateToSearch,
} from "./explorerState.js";

test("shareable state round-trips filters, view, and metric", () => {
  const filters = {
    start: "2024-01-01",
    end: "2025-12-31",
    castDne: ["noc"],
    districts: ["P07"],
    zoneTypes: ["RES", "MIX"],
    sameZones: true,
  };

  const search = stateToSearch(filters, "table", "pressure", false);
  assert.deepEqual(initialStateFromSearch(search), {
    view: "table",
    metric: "pressure",
    socialAsResidents: false,
    filters,
  });
  assert.equal(initialStateFromSearch("page=explorer").socialAsResidents, true);
});

test("the default selection keeps the address short", () => {
  assert.equal(stateToSearch(DEFAULT_FILTERS, "charts", "permits-spaces"), "page=explorer");
  assert.deepEqual(initialStateFromSearch("").filters, DEFAULT_FILTERS);
  assert.deepEqual(
    defaultFiltersFor({ cast_dne: ["noc", "den"], zone_types: ["RES"] }),
    { ...DEFAULT_FILTERS, castDne: ["noc"], zoneTypes: ["RES"] },
  );
});

test("invalid URL state falls back to the primary view", () => {
  const state = initialStateFromSearch("view=unknown&metric=unknown");
  assert.equal(state.view, "charts");
  assert.equal(state.metric, "permits-spaces");
});

test("month boundaries use the full selected month", () => {
  assert.equal(monthStart("2024-02"), "2024-02-01");
  assert.equal(monthEnd("2024-02"), "2024-02-29");
  assert.equal(monthEnd("2025-02"), "2025-02-28");
});

test("empty and complete multiselects both mean all values", () => {
  assert.equal(selectionIsAll([], ["A", "B"]), true);
  assert.equal(selectionIsAll(["B", "A"], ["A", "B"]), true);
  assert.equal(selectionIsAll(["A"], ["A", "B"]), false);
});


test("the locality minimum survives sharing without changing global filters", () => {
  for (const minimum of [0, 50, 100, 200]) {
    const url = stateToSearch(DEFAULT_FILTERS, "charts", "pressure", true, minimum);
    assert.equal(minimumFromSearch(url), minimum);
    assert.deepEqual(initialStateFromSearch(url).filters, DEFAULT_FILTERS);
  }
  assert.equal(minimumFromSearch("min_spaces=42"), 50);
  assert.equal(minimumFromSearch(""), 50);
});

test("districts survive a shared link and are sent together to the API", () => {
  const districts = ["P02", "P07"];
  const search = stateToSearch({ ...DEFAULT_FILTERS, districts }, "charts", "pressure");
  const restored = initialStateFromSearch(search).filters;
  assert.deepEqual(restored.districts, districts);
  assert.deepEqual(new URLSearchParams(queryFor(restored)).getAll("district"), districts);
});
