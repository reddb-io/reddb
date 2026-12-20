// Generated from packages/catalogue/specs/base/input-group.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const inputGroupSpec = tv({
  slots: {
    root: "flex flex-row items-center min-w-0 w-full",
    addon: "",
    field: "min-w-0 flex-1",
    action: "",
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
        root: "min-h-[var(--reddb-spatial-control-height-md)]",
      },
      lg: {
        root: "min-h-[var(--reddb-spatial-control-height-lg)]",
      },
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type InputGroupSpecVariants = VariantProps<typeof inputGroupSpec>;

export const INPUT_GROUP_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
