import test from "node:test";
import assert from "node:assert/strict";
import { COLORS, MAP_METRICS, NO_DATA, mapPalette, mapSettings, metricColor } from "./mapMetrics.js";

test("zero, unavailable and over-capacity observations have distinct colours", () => {
  const { occupancy } = MAP_METRICS;
  assert.equal(metricColor(occupancy, null), NO_DATA);
  assert.equal(metricColor(occupancy, 0), COLORS[0]);
  assert.equal(metricColor(occupancy, 0.9), COLORS[3]);
  assert.equal(metricColor(occupancy, 1.2), COLORS[4]);
});

test("shared map links preserve the metric and layer", () => {
  assert.deepEqual(mapSettings("?map_metric=unpaid&layer=sections"), { metric: "unpaid", layer: "sections" });
  assert.deepEqual(mapSettings("?section=A&map_metric=invalid"), { metric: "pressure", layer: "sections" });
});

test("dark map fills match the legend at each threshold and distinguish missing data", () => {
  const { ramp, noData } = mapPalette(true);
  assert.equal(new Set([...ramp, noData]).size, 6);
  for (const metric of Object.values(MAP_METRICS).filter((entry) => entry.breaks)) {
    assert.deepEqual([0, ...metric.breaks].map((value) => metricColor(metric, value, true)), ramp);
    assert.equal(metricColor(metric, null, true), noData);
  }
});
