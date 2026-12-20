// Generated from packages/catalogue/specs/base/empty-state.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const emptyStateSpec = tv(
  {
    slots: {
      root: "flex flex-col items-center justify-center rounded-lg text-center",
      media: "text-ink-muted",
      title: "text-foreground font-medium",
      description: "text-ink-muted",
      hint: "rounded-md border border-muted text-ink-muted text-caption font-code",
      actions: "flex flex-wrap items-center justify-center gap-[var(--reddb-spatial-gap-md)]",
    },
    variants: {
      size: {
        sm: {
          root: "gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-lg)]",
          title: "text-label",
          description: "text-caption",
        },
        md: {
          root: "gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-lg)] py-10",
          title: "text-heading",
          description: "text-body",
        },
      },
      bordered: {
        true: {
          root: "border border-muted border-dashed",
        },
        false: {
          root: "border border-transparent",
        },
      },
    },
    defaultVariants: {
      size: "md",
      bordered: true,
    },
  },
  typeRoleMerge,
);

export type EmptyStateSpecVariants = VariantProps<typeof emptyStateSpec>;

export const EMPTY_STATE_SPEC_SIZE_OPTIONS = ["sm", "md"] as const;
