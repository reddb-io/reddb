// Generated from packages/catalogue/specs/base/radio-group.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const radioGroupSpec = tv(
  {
    slots: {
      root: "grid gap-[var(--reddb-spatial-layout-gap-sm)] p-0 min-w-0 border-0",
      list: "grid gap-[var(--reddb-spatial-gap-sm)]",
      option: "flex items-center gap-[var(--reddb-spatial-gap-sm)] text-foreground text-label font-regular",
      choice: "size-[var(--reddb-spatial-control-height-sm)] shrink-0",
      box: "size-[var(--reddb-spatial-icon-size-md)] rounded-full bg-elevation-base-surface border border-control-edge",
      content: "grid gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      label: "",
      description: "text-ink-muted text-caption",
    },
    variants: {
      variant: {
        list: {},
        cards: {
          option: "items-start p-[var(--reddb-spatial-inset-md)] rounded-md border border-control-edge",
          label: "text-body font-medium",
        },
      },
    },
    defaultVariants: {
      variant: "list",
    },
  },
  typeRoleMerge,
);

export type RadioGroupSpecVariants = VariantProps<typeof radioGroupSpec>;

export const RADIO_GROUP_SPEC_VARIANT_OPTIONS = ["list", "cards"] as const;
