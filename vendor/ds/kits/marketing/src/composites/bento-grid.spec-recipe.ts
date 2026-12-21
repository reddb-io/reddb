// Generated from packages/catalogue/specs/marketing/bento-grid.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const bentoGridSpec = tv({
  slots: {
    frame: "min-w-0 w-full",
    root: "gap-[var(--reddb-spatial-gap-lg)]",
    item: "min-w-0",
    card: "h-full overflow-hidden",
    content: "p-[var(--reddb-spatial-inset-md)]",
  },
  variants: {
    size: {
      xs: {
        root: "gap-[var(--reddb-spatial-gap-sm)]",
        content: "p-[var(--reddb-spatial-inset-sm)]",
      },
      sm: {
        root: "gap-[var(--reddb-spatial-gap-md)]",
        content: "p-[var(--reddb-spatial-inset-sm)]",
      },
      md: {},
      lg: {
        root: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        content: "p-[var(--reddb-spatial-inset-lg)]",
      },
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type BentoGridSpecVariants = VariantProps<typeof bentoGridSpec>;

export const BENTO_GRID_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
