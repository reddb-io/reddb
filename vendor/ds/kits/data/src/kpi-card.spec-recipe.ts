// Generated from packages/catalogue/specs/data/kpi-card.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const kpiCardSpec = tv(
  {
    slots: {
      root: "grid gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)] min-w-0 w-full rounded-lg bg-elevation-raised-surface border border-muted text-foreground transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)] reddb-lift-reach",
      label: "text-caption",
      value: "text-title numeric",
      sparkline: "min-w-0 [--reddb-composition-inset:0px]",
    },
    variants: {
      size: {
        xs: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
          value: "text-heading",
        },
        sm: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
        },
        md: {},
        lg: {
          root: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type KpiCardSpecVariants = VariantProps<typeof kpiCardSpec>;

export const KPI_CARD_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
