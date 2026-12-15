// Generated 1:1 from packages/catalogue/specs/data/viz-frame.spec.json (ADR 0063 & ADR 0065).
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const vizFrame = tv(
  {
    slots: {
      root: "flex flex-col gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)] min-w-0 w-full rounded-lg bg-elevation-raised-surface border border-muted text-foreground overflow-hidden",
      header: "flex flex-row flex-wrap items-start justify-between gap-[var(--reddb-spatial-gap-md)] min-w-0",
      heading: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      title: "m-0 text-heading font-medium text-foreground",
      subtitle: "m-0 text-caption text-ink-muted",
      toolbar: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
      stage: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0 w-full overflow-hidden",
      state:
        "flex flex-col items-center justify-center gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)] rounded-md bg-elevation-sunken-surface text-ink-muted text-body transition-[transform,opacity] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)]",
      notice:
        "flex flex-row items-center justify-between gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] rounded-md bg-elevation-sunken-surface text-caption text-ink-muted",
      legend: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] text-caption text-ink-muted",
      footer:
        "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted",
    },
    variants: {
      surface: {
        card: {
          root: "bg-elevation-raised-surface border border-muted p-[var(--reddb-spatial-inset-md)] transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)]",
        },
        bare: {
          root: "bg-transparent border-0 p-0 rounded-none [--reddb-composition-inset:0px]",
        },
      },
      compact: {
        true: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)] rounded-lg [--reddb-composition-inset:0px]",
          header: "items-center gap-[var(--reddb-spatial-gap-sm)]",
          title: "text-label font-medium leading-tight truncate",
          stage: "flex-1 min-h-0",
        },
        false: {},
      },
    },
    defaultVariants: {
      surface: "card",
      compact: false,
    },
  },
  typeRoleMerge,
);

export type VizFrameVariants = VariantProps<typeof vizFrame>;
export type VizFrameSurface = NonNullable<VizFrameVariants["surface"]>;
