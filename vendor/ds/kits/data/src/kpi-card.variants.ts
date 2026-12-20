import { TONES, type Tone, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { KPI_CARD_SPEC_SIZE_OPTIONS, kpiCardSpec } from "./kpi-card.spec-recipe";

/** A KpiCard's four sizes, each relative to Density; `md` is the default card. */
export const KPI_CARD_SIZES = KPI_CARD_SPEC_SIZE_OPTIONS;
export type KpiCardSize = (typeof KPI_CARD_SIZES)[number];

// The neutral card in its default layout is the Spec's (kpi-card.spec.json):
// the root's grid, spacing, surface and lift, the label's and the figure's
// type roles, the bare sparkline, and each size's inset, gap and figure role. `tone` and `layout` replace what they
// change; everything else here belongs to the web.
export const kpiCard = tv({
  extend: kpiCardSpec,
  slots: {
    // The Spec's slots, named so the variants below may address them. In a
    // MetricStrip the card spans the strip's rows through a subgrid, so labels,
    // figures and actions sit level across a row: the card reads its parent,
    // the strip never reaches into the card.
    root: "[[data-metric-strip]>&]:row-span-2 [[data-metric-strip]>&]:grid-rows-subgrid [[data-metric-strip]:has([data-kpi-action])>&]:row-span-3",
    sparkline: "",
    reading: "flex min-w-0 flex-col justify-between",
    details:
      "col-span-full grid content-start gap-[var(--reddb-spatial-gap-md)]",
    label: "m-0 wrap-break-word",
    // The figure reads in the Theme's title role: its size, weight, tracking
    // and line height follow the Theme, never a raw step.
    value: "m-0 wrap-break-word numeric",
    delta:
      "m-0 inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] text-label numeric",
    context:
      "col-span-full flex min-w-0 flex-wrap items-baseline justify-between gap-x-[var(--reddb-spatial-gap-md)] gap-y-[var(--reddb-spatial-gap-sm)]",
    description: "m-0 text-caption",
    action: "col-span-full self-end [[data-metric-strip]_&]:row-start-3",
  },
  variants: {
    layout: {
      default: {},
      compact: {
        root: "relative overflow-hidden gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)] rounded-lg",
        value: "whitespace-nowrap text-heading font-bold leading-tight numeric",
        label: "min-w-0 truncate text-caption uppercase tracking-wide",
        delta: "shrink-0 text-caption font-code font-medium numeric",
        details: "gap-[var(--reddb-spatial-gap-sm)]",
        sparkline: "min-w-0 w-full overflow-hidden [--reddb-composition-inset:0px]",
      },
    },
    // A requested trend shares the value's band instead of adding another
    // card-sized row. Placement is split by `layout` in compoundVariants so
    // `compact` never inherits `default`'s unconditional `col-start-2`.
    trend: {
      true: {},
    },
    tone: {
      neutral: {
        // A neutral card leaves its chart in the Series Role the chart names:
        // a measurement on a quiet ground is never the Brand red.
        label: "text-ink-muted",
        description: "text-ink-muted",
      },
      success: {
        root: "border-[var(--reddb-color-feedback-success-border)] bg-[var(--reddb-color-feedback-success-surface)] text-[var(--reddb-color-feedback-success-foreground)] [--reddb-composition-accent:var(--reddb-color-feedback-success-foreground)]",
      },
      warning: {
        root: "border-[var(--reddb-color-feedback-warning-border)] bg-[var(--reddb-color-feedback-warning-surface)] text-[var(--reddb-color-feedback-warning-foreground)] [--reddb-composition-accent:var(--reddb-color-feedback-warning-foreground)]",
      },
      danger: {
        root: "border-[var(--reddb-color-feedback-danger-border)] bg-[var(--reddb-color-feedback-danger-surface)] text-[var(--reddb-color-feedback-danger-foreground)] [--reddb-composition-accent:var(--reddb-color-feedback-danger-foreground)]",
      },
      info: {
        root: "border-[var(--reddb-color-feedback-info-border)] bg-[var(--reddb-color-feedback-info-surface)] text-[var(--reddb-color-feedback-info-foreground)] [--reddb-composition-accent:var(--reddb-color-feedback-info-foreground)]",
      },
    },
    /** The delta's meaning under the card's polarity, never its bare sign. */
    sentiment: {
      improvement: {},
      regression: {},
      neutral: {},
    },
  },
  compoundVariants: [
    {
      layout: "default",
      trend: true,
      class: {
        root: "grid-cols-[minmax(0,2fr)_minmax(0,1fr)]",
        sparkline: "col-start-2 row-start-1 self-center",
      },
    },
    {
      layout: "compact",
      trend: true,
      class: {
        // Always stack value above full-width sparkline in compact wallboard
        // mode so digits and curve never collide at any container width and
        // the sparkline keeps full horizontal resolution.
        root: "grid-cols-1",
        reading: "col-span-full",
        sparkline: "col-span-full w-full",
      },
    },
    {
      tone: "neutral",
      sentiment: "improvement",
      class: {
        delta: "text-feedback-success-foreground",
      },
    },
    {
      tone: "neutral",
      sentiment: "regression",
      class: {
        delta: "text-feedback-danger-foreground",
      },
    },
    {
      tone: "neutral",
      sentiment: "neutral",
      class: { delta: "text-ink-muted" },
    },
  ],
  defaultVariants: { tone: "neutral", layout: "default", size: "md" },
}, typeRoleMerge);

export type KpiCardVariants = VariantProps<typeof kpiCard>;
/** The tones a KpiCard accepts: the shared vocabulary Base exports. */
export type KpiCardTone = Tone;
/** The tones a KpiCard accepts, in the shared order. */
export const KPI_CARD_TONES = TONES satisfies readonly NonNullable<
  KpiCardVariants["tone"]
>[];
