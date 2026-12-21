// Generated from packages/catalogue/specs/marketing/stat-band.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const statBandSpec = tv(
  {
    slots: {
      root: "w-full text-foreground",
      list: "grid",
      item: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      metric: "text-foreground text-title numeric",
      claim: "text-ink-muted text-caption",
    },
    variants: {
      layout: {
        band: {
          root: "py-[var(--reddb-spatial-section-inset)]",
          list: "gap-[var(--reddb-spatial-layout-gap-md)]",
        },
        grid: {
          item: "p-[var(--reddb-spatial-inset-md)]",
          metric: "text-heading",
        },
      },
      size: {
        xs: {},
        sm: {},
        md: {},
        lg: {},
      },
    },
    compoundVariants: [
      {
        layout: "band",
        size: "xs",
        class: {
          root: "py-[var(--reddb-spatial-inset-md)]",
          list: "gap-[var(--reddb-spatial-gap-lg)]",
          metric: "text-heading",
        },
      },
      {
        layout: "band",
        size: "sm",
        class: {
          root: "py-[var(--reddb-spatial-inset-lg)]",
          list: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        },
      },
      {
        layout: "band",
        size: "lg",
        class: {
          root: "py-[var(--reddb-spatial-section-gap)]",
          list: "gap-[var(--reddb-spatial-layout-gap-lg)]",
          metric: "text-display",
        },
      },
      {
        layout: "grid",
        size: "xs",
        class: {
          item: "p-[var(--reddb-spatial-inset-sm)]",
          metric: "text-body",
        },
      },
      {
        layout: "grid",
        size: "sm",
        class: {
          item: "p-[var(--reddb-spatial-inset-sm)]",
        },
      },
      {
        layout: "grid",
        size: "lg",
        class: {
          item: "p-[var(--reddb-spatial-inset-lg)]",
          metric: "text-title",
        },
      },
    ],
    defaultVariants: {
      layout: "band",
      size: "md",
    },
  },
  typeRoleMerge,
);

export type StatBandSpecVariants = VariantProps<typeof statBandSpec>;

export const STAT_BAND_SPEC_LAYOUT_OPTIONS = ["band", "grid"] as const;
export const STAT_BAND_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
