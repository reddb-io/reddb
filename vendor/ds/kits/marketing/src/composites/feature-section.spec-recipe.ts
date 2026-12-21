// Generated from packages/catalogue/specs/marketing/feature-section.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const featureSectionSpec = tv({
  slots: {
    root: "w-full",
    layout: "flex flex-col items-center gap-[var(--reddb-spatial-layout-gap-lg)] w-full",
    media: "min-w-0 flex-1 rounded-lg bg-muted overflow-hidden",
    content: "min-w-0 flex-1",
    story: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
    body: "text-foreground",
    actions: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
  },
  variants: {
    size: {
      xs: {
        layout: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        story: "gap-[var(--reddb-spatial-gap-lg)]",
      },
      sm: {
        layout: "gap-[var(--reddb-spatial-layout-gap-md)]",
        story: "gap-[var(--reddb-spatial-layout-gap-sm)]",
      },
      md: {},
      lg: {
        layout: "gap-[var(--reddb-spatial-section-gap)]",
        story: "gap-[var(--reddb-spatial-layout-gap-lg)]",
      },
    },
    mediaSide: {
      start: {},
      end: {},
    },
  },
  defaultVariants: {
    size: "md",
    mediaSide: "start",
  },
});

export type FeatureSectionSpecVariants = VariantProps<typeof featureSectionSpec>;

export const FEATURE_SECTION_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const FEATURE_SECTION_SPEC_MEDIA_SIDE_OPTIONS = ["start", "end"] as const;
