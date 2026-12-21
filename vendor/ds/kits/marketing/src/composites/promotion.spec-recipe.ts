// Generated from packages/catalogue/specs/marketing/promotion.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const promotionSpec = tv(
  {
    slots: {
      root: "w-full overflow-hidden",
      layout: "grid items-center gap-[var(--reddb-spatial-layout-gap-lg)]",
      copy: "flex flex-col items-start gap-[var(--reddb-spatial-layout-gap-md)] p-[var(--reddb-spatial-inset-lg)] min-w-0",
      heading: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)] min-w-0",
      title: "text-foreground text-title",
      description: "text-ink-muted text-body",
      media: "min-w-0 rounded-lg overflow-hidden",
    },
    variants: {
      size: {
        xs: {
          copy: "gap-[var(--reddb-spatial-layout-gap-sm)] p-[var(--reddb-spatial-inset-md)]",
          heading: "gap-[var(--reddb-spatial-gap-md)]",
          title: "text-heading",
        },
        sm: {
          copy: "p-[var(--reddb-spatial-inset-md)]",
          heading: "gap-[var(--reddb-spatial-gap-lg)]",
        },
        md: {},
        lg: {
          copy: "gap-[var(--reddb-spatial-layout-gap-lg)] p-[var(--reddb-spatial-section-inset)]",
          heading: "gap-[var(--reddb-spatial-layout-gap-md)]",
          title: "text-display",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type PromotionSpecVariants = VariantProps<typeof promotionSpec>;

export const PROMOTION_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
