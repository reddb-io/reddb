// Generated from packages/catalogue/specs/marketing/tier.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const tierSpec = tv(
  {
    slots: {
      root: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)] p-[var(--reddb-spatial-inset-lg)] min-w-0 h-full rounded-lg border border-muted text-foreground",
      heading: "flex flex-col gap-[var(--reddb-spatial-gap-sm)]",
      eyebrow: "text-eyebrow",
      name: "text-heading",
      price: "text-foreground text-title",
      features: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] flex-1 text-foreground text-body",
      action: "flex flex-col",
      footnote: "text-ink-muted text-caption",
    },
    variants: {
      featured: {
        false: {},
        true: {
          root: "border border-primary",
        },
      },
    },
    defaultVariants: {
      featured: false,
    },
  },
  typeRoleMerge,
);

export type TierSpecVariants = VariantProps<typeof tierSpec>;
