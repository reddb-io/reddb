// Generated from packages/catalogue/specs/base/field.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const fieldSpec = tv(
  {
    slots: {
      root: "grid flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      label: "text-foreground text-label",
      help: "text-ink-hint text-label font-regular",
      error: "text-feedback-danger-foreground text-label",
    },
    variants: {
      layout: {
        stacked: {
          root: "w-full",
        },
        inline: {
          root: "",
        },
      },
    },
    defaultVariants: {
      layout: "stacked",
    },
  },
  typeRoleMerge,
);

export type FieldSpecVariants = VariantProps<typeof fieldSpec>;

export const FIELD_SPEC_LAYOUT_OPTIONS = ["stacked", "inline"] as const;
