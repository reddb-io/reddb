// Generated from packages/catalogue/specs/base/divider.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const dividerSpec = tv(
  {
    slots: {
      root: "shrink-0",
      rule: "h-px flex-1 bg-muted",
      label: "shrink-0 text-ink-muted text-caption",
    },
    variants: {
      orientation: {
        horizontal: {
          root: "w-full",
        },
        vertical: {
          root: "w-px",
        },
      },
      labelled: {
        false: {
          root: "bg-muted",
        },
        true: {
          root: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)]",
        },
      },
    },
    compoundVariants: [
      {
        orientation: "horizontal",
        labelled: false,
        class: {
          root: "h-px",
        },
      },
    ],
    defaultVariants: {
      orientation: "horizontal",
      labelled: false,
    },
  },
  typeRoleMerge,
);

export type DividerSpecVariants = VariantProps<typeof dividerSpec>;

export const DIVIDER_SPEC_ORIENTATION_OPTIONS = ["horizontal", "vertical"] as const;
