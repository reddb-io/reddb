// Generated from packages/catalogue/specs/marketing/content-section.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const contentSectionSpec = tv(
  {
    slots: {
      root: "w-full text-foreground",
      container: "py-[var(--reddb-spatial-section-inset)]",
      content: "flex flex-col gap-[var(--reddb-spatial-layout-gap-lg)] min-w-0",
      heading: "flex flex-col items-start gap-[var(--reddb-spatial-layout-gap-sm)] min-w-0",
      title: "text-foreground text-title",
      description: "text-ink-muted text-body",
      body: "min-w-0 text-foreground",
      actions: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
    },
    variants: {
      size: {
        xs: {
          container: "py-[var(--reddb-spatial-inset-md)]",
          content: "gap-[var(--reddb-spatial-layout-gap-sm)]",
          heading: "gap-[var(--reddb-spatial-gap-md)]",
          title: "text-heading",
        },
        sm: {
          container: "py-[var(--reddb-spatial-inset-lg)]",
          content: "gap-[var(--reddb-spatial-layout-gap-md)]",
          heading: "gap-[var(--reddb-spatial-gap-lg)]",
        },
        md: {},
        lg: {
          container: "py-[var(--reddb-spatial-section-gap)]",
          content: "gap-[var(--reddb-spatial-section-gap)]",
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

export type ContentSectionSpecVariants = VariantProps<typeof contentSectionSpec>;

export const CONTENT_SECTION_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
