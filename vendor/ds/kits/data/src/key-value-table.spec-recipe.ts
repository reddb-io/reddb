// Generated from packages/catalogue/specs/data/key-value-table.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const keyValueTableSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full rounded-md bg-elevation-base-surface border border-muted text-foreground overflow-hidden",
      header: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-table-row)] bg-elevation-sunken-surface text-caption font-medium",
      row: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-table-row)] text-label",
      name: "min-w-0",
      nameText: "min-w-0",
      value: "min-w-0 flex-1",
      field: "bg-elevation-raised-surface border border-muted",
    },
    variants: {
      size: {
        xs: {
          header: "min-h-[var(--reddb-spatial-row-xs)]",
          row: "min-h-[var(--reddb-spatial-row-xs)]",
        },
        sm: {
          header: "min-h-[var(--reddb-spatial-table-row)]",
          row: "min-h-[var(--reddb-spatial-table-row)]",
        },
        md: {
          header: "min-h-[var(--reddb-spatial-control-height-xl)]",
          row: "min-h-[var(--reddb-spatial-control-height-xl)]",
        },
        lg: {
          header: "gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-2xl)]",
          row: "gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-2xl)]",
        },
      },
      mono: {
        false: {},
        true: {
          value: "text-code",
        },
      },
      monoKeys: {
        false: {},
        true: {
          name: "text-code",
        },
      },
      mutedKeys: {
        false: {},
        true: {
          nameText: "text-ink-muted",
        },
      },
    },
    defaultVariants: {
      size: "sm",
      mono: false,
      monoKeys: false,
      mutedKeys: true,
    },
  },
  typeRoleMerge,
);

export type KeyValueTableSpecVariants = VariantProps<typeof keyValueTableSpec>;

export const KEY_VALUE_TABLE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
