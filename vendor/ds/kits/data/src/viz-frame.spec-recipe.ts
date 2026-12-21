// Generated from packages/catalogue/specs/data/viz-frame.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const vizFrameSpec = tv(
  {
    slots: {
      root: "flex flex-col gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)] min-w-0 w-full rounded-lg bg-elevation-raised-surface border border-muted text-foreground overflow-hidden",
      header: "flex flex-row flex-wrap items-start justify-between gap-[var(--reddb-spatial-gap-md)] min-w-0",
      heading: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      title: "text-foreground text-heading font-medium",
      subtitle: "text-ink-muted text-caption",
      toolbar: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
      stage: "flex flex-col min-w-0 w-full overflow-hidden",
      state: "flex flex-col items-center justify-center gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)] rounded-md bg-elevation-sunken-surface text-ink-muted text-body transition-[transform,opacity] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)]",
      legend: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] text-ink-muted text-caption",
      footer: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] text-ink-muted text-caption",
    },
    variants: {
      surface: {
        card: {
          root: "p-[var(--reddb-spatial-inset-md)] bg-elevation-raised-surface border border-muted transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)] reddb-lift-reach",
        },
        bare: {
          root: "p-0 rounded-none bg-transparent border-0 [--reddb-composition-inset:0px]",
        },
      },
    },
    defaultVariants: {
      surface: "card",
    },
  },
  typeRoleMerge,
);

export type VizFrameSpecVariants = VariantProps<typeof vizFrameSpec>;

export const VIZ_FRAME_SPEC_SURFACE_OPTIONS = ["card", "bare"] as const;
