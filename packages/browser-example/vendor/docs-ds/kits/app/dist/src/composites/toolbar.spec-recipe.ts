// Generated from packages/catalogue/specs/app/toolbar.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const toolbarSpec = tv(
  {
    slots: {
      root: "inline-flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)]",
      item: "inline-flex items-center shrink-0",
    },
    variants: {
      appearance: {
        outline: {
          root: "p-[var(--reddb-spatial-inset-sm)] rounded-md bg-elevation-base-surface border border-muted",
        },
        plain: {
          root: "p-0 bg-transparent border-0",
        },
      },
      orientation: {
        horizontal: {
          root: "flex-wrap",
        },
        vertical: {
          root: "flex-col items-stretch",
        },
      },
      size: {
        sm: {
          item: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-caption font-medium leading-tight",
        },
        md: {
          item: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)] text-label leading-tight",
        },
        lg: {
          item: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)] text-label leading-tight",
        },
      },
    },
    defaultVariants: {
      appearance: "outline",
      orientation: "horizontal",
      size: "md",
    },
  },
  typeRoleMerge,
);

export type ToolbarSpecVariants = VariantProps<typeof toolbarSpec>;

export const TOOLBAR_SPEC_APPEARANCE_OPTIONS = ["outline", "plain"] as const;
export const TOOLBAR_SPEC_ORIENTATION_OPTIONS = ["horizontal", "vertical"] as const;
export const TOOLBAR_SPEC_SIZE_OPTIONS = ["sm", "md", "lg"] as const;
