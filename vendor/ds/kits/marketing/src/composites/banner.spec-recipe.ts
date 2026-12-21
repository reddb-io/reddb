// Generated from packages/catalogue/specs/marketing/banner.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const bannerSpec = tv(
  {
    slots: {
      root: "w-full",
      layout: "flex flex-row items-start gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-sm)]",
      body: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0 flex-1",
      title: "text-foreground text-heading",
      content: "text-ink-muted text-caption",
      actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    },
    variants: {
      size: {
        xs: {
          layout: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-gap-md)]",
          body: "gap-0",
          title: "text-label",
        },
        sm: {
          layout: "p-[var(--reddb-spatial-gap-md)]",
        },
        md: {},
        lg: {
          layout: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-md)]",
          body: "gap-[var(--reddb-spatial-gap-md)]",
          title: "text-title",
          content: "text-body",
          actions: "gap-[var(--reddb-spatial-gap-md)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type BannerSpecVariants = VariantProps<typeof bannerSpec>;

export const BANNER_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
