// Generated from packages/catalogue/specs/app/list-row.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const listRowSpec = tv(
  {
    slots: {
      root: "flex flex-row items-center w-full shrink-0",
      leading: "flex items-center",
      text: "flex flex-col min-w-0",
      title: "text-foreground text-label",
      description: "text-ink-muted text-caption",
      trailing: "flex items-center gap-[var(--reddb-spatial-gap-md)]",
      count: "text-ink-muted text-caption",
      indicator: "flex items-center text-ink-muted",
      action: "flex items-center gap-[var(--reddb-spatial-gap-md)]",
    },
    variants: {
      size: {
        xs: {
          root: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-row-xs)]",
        },
        sm: {
          root: "gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-table-inset)] min-h-[var(--reddb-spatial-row-sm)]",
        },
        md: {
          root: "gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-row-md)]",
        },
        lg: {
          root: "gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-lg)] py-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-xl)]",
        },
      },
      variant: {
        list: {
          root: "border-b border-muted",
        },
        nav: {
          root: "px-[var(--reddb-spatial-gap-md)] rounded-sm",
        },
        group: {
          root: "not-first:mt-[var(--reddb-spatial-gap-lg)]",
          title: "text-ink-subtle text-eyebrow font-semibold",
        },
      },
    },
    defaultVariants: {
      size: "sm",
      variant: "list",
    },
  },
  typeRoleMerge,
);

export type ListRowSpecVariants = VariantProps<typeof listRowSpec>;

export const LIST_ROW_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const LIST_ROW_SPEC_VARIANT_OPTIONS = ["list", "nav", "group"] as const;
