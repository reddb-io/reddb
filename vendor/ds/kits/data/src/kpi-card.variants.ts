import { TONES, type Tone, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const kpiCard = tv({
  slots: {
    root: [
      "grid w-full min-w-0 gap-[var(--reddb-spatial-gap-md)] rounded-lg border",
      "p-[var(--reddb-spatial-inset-md)]",
      "transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)]",
    ].join(" "),
    reading: "flex min-w-0 flex-col justify-between",
    details:
      "col-span-full grid content-start gap-[var(--reddb-spatial-gap-md)]",
    label: "m-0 wrap-break-word text-caption",
    // The figure reads in the Theme's title role (ADR 0025): its size, weight,
    // tracking and line height follow the Theme, never a raw step.
    value: "m-0 wrap-break-word text-title numeric",
    delta:
      "m-0 inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] text-label numeric",
    context:
      "col-span-full flex min-w-0 flex-wrap items-baseline justify-between gap-x-[var(--reddb-spatial-gap-md)] gap-y-[var(--reddb-spatial-gap-sm)]",
    description: "m-0 text-caption",
    action: "col-span-full self-end",
    // ADR 0061: communicate bare embedded chrome via inheritable composition context,
    // never via `[&_[data-chart-kind=sparkline]]` child DOM invasion.
    sparkline: "min-w-0 [--reddb-composition-inset:0px]",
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
        root: "border-muted bg-elevation-raised-surface text-foreground",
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
  defaultVariants: { tone: "neutral", layout: "default" },
}, typeRoleMerge);

export type KpiCardVariants = VariantProps<typeof kpiCard>;
/** The tones a KpiCard accepts: the shared vocabulary Base exports (ADR 0026). */
export type KpiCardTone = Tone;
/** The tones a KpiCard accepts, in the shared order. */
export const KPI_CARD_TONES = TONES satisfies readonly NonNullable<
  KpiCardVariants["tone"]
>[];
