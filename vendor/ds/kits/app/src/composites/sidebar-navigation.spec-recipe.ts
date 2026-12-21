// Generated from packages/catalogue/specs/app/sidebar-navigation.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const sidebarNavigationSpec = tv(
  {
    slots: {
      root: "flex flex-col w-full bg-elevation-sunken-surface text-foreground",
      heading: "text-ink-subtle text-eyebrow",
      list: "flex flex-col gap-[var(--reddb-spatial-gap-sm)]",
      item: "flex flex-row items-center",
      icon: "shrink-0",
    },
    variants: {
      size: {
        xs: {
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption leading-tight",
          icon: "size-[var(--reddb-type-caption-glyph-size)]",
        },
        sm: {
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-label leading-tight",
          icon: "size-[var(--reddb-glyph-size,1em)]",
        },
        md: {
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-md)] text-body leading-tight",
          icon: "size-[var(--reddb-glyph-size,1em)]",
        },
        lg: {
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-lg)] text-body leading-tight",
          icon: "size-[var(--reddb-glyph-size,1em)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type SidebarNavigationSpecVariants = VariantProps<typeof sidebarNavigationSpec>;

export const SIDEBAR_NAVIGATION_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
