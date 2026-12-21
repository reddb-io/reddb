// Generated from packages/catalogue/specs/marketing/hero-section.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const heroSectionSpec = tv(
  {
    slots: {
      root: "py-[var(--reddb-spatial-section-inset)] w-full",
      content: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)] text-center",
      headline: "text-foreground text-display",
      lede: "text-ink-muted text-body",
      actions: "flex flex-row flex-wrap items-center justify-center gap-[var(--reddb-spatial-gap-md)]",
      trust: "text-caption",
    },
    variants: {
      size: {
        xs: {
          root: "py-[var(--reddb-spatial-inset-md)]",
          content: "gap-[var(--reddb-spatial-gap-lg)]",
          headline: "text-title",
        },
        sm: {
          root: "py-[var(--reddb-spatial-inset-lg)]",
          content: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        },
        md: {},
        lg: {
          root: "py-[var(--reddb-spatial-section-gap)]",
          content: "gap-[var(--reddb-spatial-layout-gap-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type HeroSectionSpecVariants = VariantProps<typeof heroSectionSpec>;

export const HERO_SECTION_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
