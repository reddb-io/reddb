// Generated from packages/catalogue/specs/marketing/feature-grid.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const featureGridSpec = tv(
  {
    slots: {
      root: "gap-[var(--reddb-spatial-gap-lg)]",
      item: "min-w-0",
      content: "flex flex-col p-[var(--reddb-spatial-inset-md)] h-full",
      body: "flex flex-col gap-[var(--reddb-spatial-gap-md)] min-w-0",
      title: "text-foreground text-heading",
      description: "text-ink-muted text-body",
    },
    variants: {
      size: {
        xs: {
          root: "gap-[var(--reddb-spatial-gap-md)]",
          content: "p-[var(--reddb-spatial-inset-sm)]",
          body: "gap-[var(--reddb-spatial-gap-sm)]",
        },
        sm: {
          root: "gap-[var(--reddb-spatial-gap-md)]",
        },
        md: {},
        lg: {
          root: "gap-[var(--reddb-spatial-layout-gap-sm)]",
          content: "p-[var(--reddb-spatial-inset-lg)]",
          body: "gap-[var(--reddb-spatial-gap-lg)]",
          title: "text-title",
        },
      },
      variant: {
        cards: {},
        compact: {
          root: "gap-[var(--reddb-spatial-gap-sm)]",
          content: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-sm)]",
          body: "gap-[var(--reddb-spatial-gap-sm)]",
          title: "text-body font-medium",
          description: "text-eyebrow",
        },
      },
    },
    compoundVariants: [
      {
        size: "xs",
        variant: "compact",
        class: {
          content: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-gap-md)]",
        },
      },
      {
        size: "sm",
        variant: "compact",
        class: {
          content: "p-[var(--reddb-spatial-gap-md)]",
        },
      },
      {
        size: "lg",
        variant: "compact",
        class: {
          content: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-md)]",
          body: "gap-[var(--reddb-spatial-gap-md)]",
          title: "text-heading font-medium",
        },
      },
    ],
    defaultVariants: {
      size: "md",
      variant: "cards",
    },
  },
  typeRoleMerge,
);

export type FeatureGridSpecVariants = VariantProps<typeof featureGridSpec>;

export const FEATURE_GRID_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const FEATURE_GRID_SPEC_VARIANT_OPTIONS = ["cards", "compact"] as const;
