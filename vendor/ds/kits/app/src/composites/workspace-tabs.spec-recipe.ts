// Generated from packages/catalogue/specs/app/workspace-tabs.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const workspaceTabsSpec = tv(
  {
    slots: {
      root: "flex flex-col min-h-0 min-w-0 w-full text-foreground",
      header: "flex flex-row min-w-0 shrink-0 bg-elevation-sunken-surface border-b border-elevation-base-border",
      trigger: "flex flex-row items-center justify-start min-w-[var(--reddb-spatial-target-min)]",
      status: "inline-flex items-center shrink-0 text-ink-muted text-caption",
      panel: "p-[var(--reddb-spatial-inset-md)] min-h-0 min-w-0 flex-1",
      empty: "p-[var(--reddb-spatial-inset-md)] text-ink-muted text-body",
    },
    variants: {
      size: {
        xs: {
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption",
        },
        sm: {
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-label",
        },
        md: {
          trigger: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-md)] text-body",
        },
        lg: {
          trigger: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-lg)] text-body",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type WorkspaceTabsSpecVariants = VariantProps<typeof workspaceTabsSpec>;

export const WORKSPACE_TABS_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
