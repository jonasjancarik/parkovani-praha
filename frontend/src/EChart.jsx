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

export function EChart({ option, className = "", ariaLabel, style, onPointClick }) {
  const elementRef = useRef(null);
  const clickRef = useRef(onPointClick);
  useEffect(() => { clickRef.current = onPointClick; }, [onPointClick]);

  useEffect(() => {
    if (!elementRef.current) return undefined;
    const chart = echarts.init(elementRef.current, null, { renderer: "canvas" });
    chart.setOption(option, { notMerge: true });
    chart.on("click", "series", (event) => clickRef.current?.(event));
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(elementRef.current);
    return () => {
      observer.disconnect();
      chart.dispose();
    };
  }, [option]);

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
