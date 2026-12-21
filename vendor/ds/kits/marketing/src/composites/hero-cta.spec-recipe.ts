// Generated from packages/catalogue/specs/marketing/hero-cta.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const heroCtaSpec = tv({
  base: "min-h-[var(--reddb-spatial-control-height-lg)]",
  variants: {
    size: {
      xs: "min-h-[var(--reddb-spatial-control-height-sm)]",
      sm: "min-h-[var(--reddb-spatial-control-height-md)]",
      md: "",
      lg: "min-h-[var(--reddb-spatial-control-height-xl)]",
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type HeroCtaSpecVariants = VariantProps<typeof heroCtaSpec>;

export const HERO_CTA_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
