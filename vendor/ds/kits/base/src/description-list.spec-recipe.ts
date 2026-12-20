// Generated from packages/catalogue/specs/base/description-list.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const descriptionListSpec = tv(
  {
    slots: {
      root: "grid w-full",
      item: "grid items-baseline min-w-0",
      term: "text-ink-muted text-label",
      detail: "min-w-0 text-foreground text-body",
    },
    variants: {
      size: {
        xs: {
          item: "items-center py-0 min-h-[var(--reddb-spatial-row-xs)]",
          term: "text-caption",
          detail: "text-caption",
        },
        sm: {
          item: "items-center py-0 min-h-[var(--reddb-spatial-row-sm)]",
        },
        md: {},
        lg: {
          item: "min-h-[var(--reddb-spatial-control-height-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type DescriptionListSpecVariants = VariantProps<typeof descriptionListSpec>;

export const DESCRIPTION_LIST_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
