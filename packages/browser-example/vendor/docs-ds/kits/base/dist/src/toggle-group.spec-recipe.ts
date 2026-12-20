// Generated from packages/catalogue/specs/base/toggle-group.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const toggleGroupSpec = tv(
  {
    slots: {
      root: "min-w-0",
      list: "inline-flex flex-row items-stretch gap-0 rounded-md border border-control-edge",
      option: "",
    },
    variants: {
      size: {
        "3xs": {
          list: "min-h-[var(--reddb-spatial-control-height-3xs)]",
          option: "px-[var(--reddb-spatial-gap-sm)] text-caption",
        },
        "2xs": {
          list: "min-h-[var(--reddb-spatial-control-height-2xs)]",
          option: "px-[var(--reddb-spatial-gap-sm)] text-caption",
        },
        xs: {
          list: "min-h-[var(--reddb-spatial-control-height-xs)]",
          option: "px-[var(--reddb-spatial-gap-md)] text-caption",
        },
        sm: {
          list: "min-h-[var(--reddb-spatial-control-height-sm)]",
          option: "px-[var(--reddb-spatial-inset-sm)] text-caption",
        },
        md: {
          list: "min-h-[var(--reddb-spatial-control-height-md)]",
          option: "px-[var(--reddb-spatial-inset-md)] text-label",
        },
        lg: {
          list: "min-h-[var(--reddb-spatial-control-height-lg)]",
          option: "px-[var(--reddb-spatial-inset-lg)] text-label",
        },
        xl: {
          list: "min-h-[var(--reddb-spatial-control-height-xl)]",
          option: "px-[var(--reddb-spatial-inset-lg)] text-label",
        },
        "2xl": {
          list: "min-h-[var(--reddb-spatial-control-height-2xl)]",
          option: "px-[var(--reddb-spatial-inset-lg)] text-label",
        },
      },
      variant: {
        outline: {
          list: "",
        },
        filled: {
          list: "bg-muted border-0",
        },
      },
    },
    defaultVariants: {
      size: "md",
      variant: "outline",
    },
  },
  typeRoleMerge,
);

export type ToggleGroupSpecVariants = VariantProps<typeof toggleGroupSpec>;

export const TOGGLE_GROUP_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const TOGGLE_GROUP_SPEC_VARIANT_OPTIONS = ["outline", "filled"] as const;
