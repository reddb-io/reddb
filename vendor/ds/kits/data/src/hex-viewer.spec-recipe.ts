// Generated from packages/catalogue/specs/data/hex-viewer.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const hexViewerSpec = tv(
  {
    slots: {
      root: "w-full rounded-lg bg-transparent border border-muted text-foreground overflow-auto",
      table: "text-code",
      header: "grid gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] border-b border-muted text-ink-muted font-medium",
      body: "py-[var(--reddb-spatial-inset-sm)]",
      row: "grid items-center gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-row-code)]",
      offset: "text-ink-muted",
      ascii: "text-ink-muted",
      empty: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-ink-muted",
    },
    variants: {
      size: {
        xs: {},
        sm: {
          row: "min-h-[var(--reddb-spatial-row-2xs)]",
        },
        md: {
          row: "min-h-[var(--reddb-spatial-row-xs)]",
        },
        lg: {
          row: "min-h-[var(--reddb-spatial-row-sm)]",
        },
      },
    },
    defaultVariants: {
      size: "xs",
    },
  },
  typeRoleMerge,
);

export type HexViewerSpecVariants = VariantProps<typeof hexViewerSpec>;

export const HEX_VIEWER_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
