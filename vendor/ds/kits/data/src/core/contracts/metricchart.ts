import type { ChartPalette } from "../chart-color";
import type { ChartTimestamp, ChartTimeRange } from "../../chart";
import type { IconGlyph } from "@reddb-io/design-system/base";
import type { TimeSeriesDataset, TimeSeriesVariant } from "../../time-series";
import type { ChartCurve, ChartNumberFormat, ChartLayout, ChartReadout } from "../../chart";
import type { MetricChartSize } from "../../metric-chart.variants";
/** Portable MetricChart properties shared by native adapters. */
export interface MetricChartContract {
  /** Dataset-id color tokens shared by summary, detail and legend. */
  palette?: ChartPalette;
  /** Exact continuous sample-axis viewport, shared between panels. Omitted, fits the supplied observations. Value scales still describe the supplied data. */
  timeRange?: ChartTimeRange;
  /** Linked inspection timestamp. Null clears the drawn cursor and reads the latest observation; omitted, inspection is local. The nearest retained observation supplies the exact reading. Bindable. */
  activeX?: ChartTimestamp | null;

    /** Chart chrome: roomy preserves inline details; dense overlays inspection; auto adapts to container width. All spacing inherits Density. */
    layout?: ChartLayout;
    /** Inline, overlaid or hidden sample details, or automatic placement from layout. */
    readout?: ChartReadout;
    /** Visible metric title and accessible name shared by the summary and detail. */
    label: string;
    /** Named measurements; ids and explicit Series Roles preserve identity between views. */
    data: readonly TimeSeriesDataset[];
    /** Visible period or explanation below the title. */
    description?: string;
    /** Headline aggregation across observed samples: `total` sums counters, `average` is sample-weighted, and `last` sums the last observed value of each series. Visibility never changes the headline. */
    aggregate?: "total" | "average" | "last";
    /** Formats every headline, legend, axis and table value. */
    format?: ChartNumberFormat;
    /** Formats time-axis ticks and the shared detailed reading. */
    formatX?: (value: number | Date) => string;
    /** Stacked columns by default; line and area use the same summary/detail contract. */
    variant?: TimeSeriesVariant;
    /** Smooth monotone curves by default; `linear` preserves straight segments in both the summary and detail. Bars are unchanged. */
    curve?: ChartCurve;
    /** `summary` omits axes and grid; `full` includes axes and sample exploration. */
    presentation?: "summary" | "full";
    /** The card's inset and rhythm and the plot's height, relative to Density: `xs` is a dense tile, `sm` the summary's default with a three-row plot, `md` the full chart's default with six rows, `lg` a headline chart on the lg inset with ten rows. */
    size?: MetricChartSize;
    /** Explicit plot height in pixels, shared with other charts when supplied. */
    height?: number;
    /** Optional application-owned detail destination, rendered as a native Explore link. */
    detailHref?: string;
    /** Visible text of the application-owned detail link. */
    detailLabel?: string;
    /** Whether to offer the built-in expanded view. Defaults to true. */
    expandable?: boolean;
    /** Optional consumer-supplied glyph for the expanded-view action. Omitted, its visible text is Expand. Always rendered through Base Icon. */
    expandIcon?: IconGlyph;
    /** Bindable visibility of the expanded view. */
    expanded?: boolean;
    /** Dataset ids hidden in both summary and expanded plots. Bindable. */
    hiddenSeries?: readonly string[];
}
