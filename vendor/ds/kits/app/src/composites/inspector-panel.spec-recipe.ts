// Generated from packages/catalogue/specs/app/inspector-panel.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const inspectorPanelSpec = tv({
  slots: {
    root: "flex flex-col min-h-0 min-w-0 bg-elevation-base-surface text-foreground",
    header: "flex flex-row flex-wrap items-start justify-between min-w-0 shrink-0 bg-elevation-base-surface border-b border-muted",
    identity: "min-w-0 flex-1",
    actions: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)] shrink-0",
    body: "min-w-0",
    views: "min-w-0 basis-full",
  },
  variants: {
    size: {
      xs: {
        header: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-gap-md)]",
        body: "p-[var(--reddb-spatial-gap-md)]",
      },
      sm: {
        header: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
        body: "p-[var(--reddb-spatial-inset-sm)]",
      },
      md: {
        header: "gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)]",
        body: "p-[var(--reddb-spatial-inset-md)]",
      },
      lg: {
        header: "gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-lg)]",
        body: "p-[var(--reddb-spatial-inset-lg)]",
      },
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type InspectorPanelSpecVariants = VariantProps<typeof inspectorPanelSpec>;

export const INSPECTOR_PANEL_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
