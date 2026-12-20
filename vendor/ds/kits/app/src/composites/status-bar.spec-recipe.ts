// Generated from packages/catalogue/specs/app/status-bar.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const statusBarSpec = tv(
  {
    slots: {
      root: "flex flex-row items-center justify-between gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-sm)] w-full bg-elevation-sunken-surface text-ink-muted text-caption",
      group: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] min-w-0",
      item: "inline-flex flex-row items-center gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-sm)] rounded-sm",
      control: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)]",
    },
    variants: {
      size: {
        xs: {
          root: "min-h-[var(--reddb-spatial-control-height-xs)]",
        },
        sm: {
          root: "min-h-[var(--reddb-spatial-control-height-sm)]",
        },
        md: {
          root: "min-h-[var(--reddb-spatial-control-height-md)] text-label",
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)]",
        },
        lg: {
          root: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-lg)] text-label",
          item: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-gap-md)]",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type StatusBarSpecVariants = VariantProps<typeof statusBarSpec>;

export const STATUS_BAR_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
