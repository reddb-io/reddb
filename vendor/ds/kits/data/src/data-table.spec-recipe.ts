// Generated from packages/catalogue/specs/data/data-table.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const dataTableSpec = tv(
  {
    slots: {
      frame: "min-w-0 rounded-lg border border-elevation-base-border overflow-auto",
      caption: "px-[var(--reddb-spatial-inset-md)] pb-[var(--reddb-spatial-inset-sm)] text-foreground text-body font-medium",
      header: "bg-elevation-sunken-surface text-ink-muted",
      head: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-table-inset)] h-[var(--reddb-spatial-table-row)] border-0 border-b border-elevation-base-border text-ink-muted text-caption font-medium tracking-wide",
      row: "border-b border-muted",
      cell: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-table-inset)] h-[var(--reddb-spatial-table-row)] text-body",
      text: "truncate",
    },
    variants: {
      size: {
        xs: {
          head: "px-[var(--reddb-spatial-inset-sm)] py-0 h-[var(--reddb-spatial-row-xs)]",
          cell: "px-[var(--reddb-spatial-inset-sm)] py-0 h-[var(--reddb-spatial-row-xs)]",
        },
        sm: {
          head: "py-0 h-[var(--reddb-spatial-row-sm)]",
          cell: "py-0 h-[var(--reddb-spatial-row-sm)]",
        },
        md: {},
        lg: {
          head: "px-[var(--reddb-spatial-inset-lg)] h-[var(--reddb-spatial-control-height-2xl)]",
          cell: "px-[var(--reddb-spatial-inset-lg)] h-[var(--reddb-spatial-control-height-2xl)]",
        },
      },
      summary: {
        false: {},
        true: {
          frame: "rounded-none border-0 border-b border-elevation-base-border",
          header: "bg-transparent",
          head: "tracking-normal",
        },
      },
    },
    defaultVariants: {
      size: "md",
      summary: false,
    },
  },
  typeRoleMerge,
);

export type DataTableSpecVariants = VariantProps<typeof dataTableSpec>;

export const DATA_TABLE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
