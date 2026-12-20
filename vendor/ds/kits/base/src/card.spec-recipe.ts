// Generated from packages/catalogue/specs/base/card.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const cardSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full rounded-lg bg-elevation-raised-surface border border-muted text-foreground overflow-hidden",
      header: "flex flex-col gap-[var(--reddb-spatial-gap-sm)]",
      title: "text-foreground text-heading leading-tight",
      description: "text-ink-muted text-caption",
      body: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)] min-w-0",
      footer: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
    },
    variants: {
      variant: {
        outline: {
          root: "border border-muted",
        },
        plain: {
          root: "border border-transparent",
        },
      },
      padding: {
        none: {
          header: "p-0",
          body: "p-0",
          footer: "p-0",
        },
        sm: {
          header: "p-[var(--reddb-spatial-inset-sm)]",
          body: "p-[var(--reddb-spatial-inset-sm)]",
          footer: "p-[var(--reddb-spatial-inset-sm)]",
        },
        md: {
          header: "p-[var(--reddb-spatial-inset-md)]",
          body: "p-[var(--reddb-spatial-inset-md)]",
          footer: "p-[var(--reddb-spatial-inset-md)]",
        },
      },
    },
    defaultVariants: {
      variant: "outline",
      padding: "md",
    },
  },
  typeRoleMerge,
);

export type CardSpecVariants = VariantProps<typeof cardSpec>;

export const CARD_SPEC_VARIANT_OPTIONS = ["outline", "plain"] as const;
export const CARD_SPEC_PADDING_OPTIONS = ["none", "sm", "md"] as const;
