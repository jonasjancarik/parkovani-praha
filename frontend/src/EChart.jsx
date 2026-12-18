import { useTheme } from "./Theme.jsx";
import { useEffect, useRef } from "react";
import * as echarts from "echarts/core";
import { BarChart, LineChart, ScatterChart, TreemapChart } from "echarts/charts";
import {
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from "echarts/components";
import { LabelLayout } from "echarts/features";
import { CanvasRenderer } from "echarts/renderers";

echarts.use([
  BarChart,
  CanvasRenderer,
  GridComponent,
  LabelLayout,
  LegendComponent,
  LineChart,
  ScatterChart,
  TooltipComponent,
  TreemapChart,
]);

function chartTheme(colors) {
  const axis = {
    axisLabel: { color: colors.muted },
    nameTextStyle: { color: colors.muted },
    axisLine: { lineStyle: { color: colors.axis } },
    splitLine: { lineStyle: { color: colors.grid } },
  };
  return {
    darkMode: colors.dark,
    textStyle: { fontFamily: "Inter, sans-serif", color: colors.ink },
    categoryAxis: axis, valueAxis: axis, timeAxis: axis,
    legend: {
      textStyle: { color: colors.ink },
      pageTextStyle: { color: colors.muted },
      pageIconColor: colors.ink, pageIconInactiveColor: colors.axis,
      inactiveColor: colors.axis,
    },
    tooltip: {
      confine: true,
      backgroundColor: colors.surface, borderColor: colors.border,
      textStyle: { color: colors.ink, fontFamily: "Inter, sans-serif", fontSize: 13 },
    },
    axisPointer: {
      lineStyle: { color: colors.axis },
      shadowStyle: { color: colors.dark ? "rgba(255,255,255,.08)" : "rgba(0,0,0,.06)" },
      label: { color: colors.paper, backgroundColor: colors.ink },
    },
  };
}

export function EChart({ option, className = "", ariaLabel, style, onPointClick }) {
  const { colors } = useTheme();
  const elementRef = useRef(null);
  const clickRef = useRef(onPointClick);
  useEffect(() => { clickRef.current = onPointClick; }, [onPointClick]);

  useEffect(() => {
    if (!elementRef.current) return undefined;
    const chart = echarts.init(elementRef.current, chartTheme(colors), { renderer: "canvas" });
    chart.setOption(option, { notMerge: true });
    chart.on("click", "series", (event) => clickRef.current?.(event));
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(elementRef.current);
    return () => {
      observer.disconnect();
      chart.dispose();
    };
  }, [option, colors]);

  return (
    <div
      ref={elementRef}
      className={className}
      style={style}
      role="img"
      aria-label={ariaLabel}
    />
  );
}
