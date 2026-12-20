// Generated from packages/catalogue/specs/marketing/hero.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const heroSpec = tv(
  {
    slots: {
      root: "w-full overflow-hidden",
      container: "py-[var(--reddb-spatial-section-inset)]",
      layout: "grid items-center gap-[var(--reddb-spatial-layout-gap-lg)] w-full",
      content: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)] min-w-0",
      title: "text-foreground text-title",
      description: "text-ink-muted text-body",
      actions: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
      media: "min-w-0 overflow-hidden",
    },
    variants: {
      size: {
        xs: {
          container: "py-[var(--reddb-spatial-inset-md)]",
          layout: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        },
        sm: {
          container: "py-[var(--reddb-spatial-inset-lg)]",
          layout: "gap-[var(--reddb-spatial-layout-gap-md)]",
        },
        md: {},
        lg: {
          container: "py-[var(--reddb-spatial-section-gap)]",
          layout: "gap-[var(--reddb-spatial-section-gap)]",
        },
      },
      scale: {
        standard: {},
        headline: {
          content: "gap-[var(--reddb-spatial-layout-gap-md)]",
          title: "text-display",
        },
        display: {
          content: "gap-[var(--reddb-spatial-layout-gap-md)]",
          title: "text-display",
        },
      },
      mediaFrame: {
        rounded: {
          media: "rounded-lg",
        },
        flush: {
          media: "rounded-none",
        },
      },
    },
    defaultVariants: {
      size: "md",
      scale: "standard",
      mediaFrame: "rounded",
    },
  },
  typeRoleMerge,
);

export type HeroSpecVariants = VariantProps<typeof heroSpec>;

export const HERO_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const HERO_SPEC_SCALE_OPTIONS = ["standard", "headline", "display"] as const;
export const HERO_SPEC_MEDIA_FRAME_OPTIONS = ["rounded", "flush"] as const;
