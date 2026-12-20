// Generated from packages/catalogue/specs/base/disclosure.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const disclosureSpec = tv(
  {
    slots: {
      root: "rounded-md border border-muted",
      trigger: "justify-between w-full",
      content: "p-[var(--reddb-spatial-inset-md)] text-foreground",
    },
    variants: {
      variant: {
        framed: {
          root: "",
        },
        flush: {
          root: "rounded-none border-0",
          trigger: "px-0 min-h-[var(--reddb-spatial-row-sm)] border-0 text-ink-muted text-eyebrow",
          content: "p-0",
        },
      },
    },
    defaultVariants: {
      variant: "framed",
    },
  },
  typeRoleMerge,
);

export type DisclosureSpecVariants = VariantProps<typeof disclosureSpec>;

export const DISCLOSURE_SPEC_VARIANT_OPTIONS = ["framed", "flush"] as const;
