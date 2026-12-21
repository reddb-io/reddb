// Generated from packages/catalogue/specs/data/table-explorer.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const tableExplorerSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full text-foreground",
      toolbar: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] bg-elevation-sunken-surface border-b border-elevation-base-border text-caption",
      filters: "grid gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)] bg-elevation-sunken-surface border-b border-elevation-base-border",
      filter: "grid gap-[var(--reddb-spatial-gap-sm)] min-w-0 text-ink-muted text-caption",
      grid: "p-[var(--reddb-spatial-inset-sm)] min-h-0 flex-1 overflow-hidden",
      table: "font-code",
      footer: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] bg-elevation-sunken-surface border-t border-elevation-base-border text-ink-muted text-caption",
    },
    variants: {
      size: {
        xs: {
          toolbar: "px-[var(--reddb-spatial-inset-sm)]",
          footer: "px-[var(--reddb-spatial-inset-sm)]",
        },
        sm: {},
        md: {},
        lg: {
          toolbar: "px-[var(--reddb-spatial-inset-lg)]",
          footer: "px-[var(--reddb-spatial-inset-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type TableExplorerSpecVariants = VariantProps<typeof tableExplorerSpec>;

export const TABLE_EXPLORER_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
