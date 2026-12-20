// Generated from packages/catalogue/specs/app/sidebar-panel.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const sidebarPanelSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 text-foreground",
      toolbar: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] shrink-0",
      header: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] min-w-0 shrink-0",
      lead: "flex flex-col min-w-0",
      title: "min-w-0 text-foreground text-heading leading-snug",
      eyebrow: "min-w-0 text-ink-subtle text-eyebrow leading-snug",
      controls: "grid flex-col gap-[var(--reddb-spatial-gap-md)] shrink-0",
      body: "min-w-0 flex-1",
      footer: "grid flex-col gap-[var(--reddb-spatial-gap-md)] shrink-0",
    },
    variants: {
      size: {
        xs: {
          header: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-md)] pt-[var(--reddb-spatial-gap-md)] pb-[var(--reddb-spatial-gap-sm)]",
          title: "text-label font-semibold leading-snug",
          controls: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-md)]",
          body: "px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-gap-sm)]",
          footer: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-gap-sm)]",
        },
        sm: {
          header: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] pt-[var(--reddb-spatial-inset-sm)] pb-[var(--reddb-spatial-gap-sm)]",
          title: "text-label font-semibold leading-snug",
          controls: "gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)]",
          body: "px-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-gap-md)]",
          footer: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-gap-md)]",
        },
        md: {
          header: "px-[var(--reddb-spatial-inset-md)] pt-[var(--reddb-spatial-inset-md)] pb-[var(--reddb-spatial-gap-md)]",
          controls: "px-[var(--reddb-spatial-inset-md)]",
          body: "px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)]",
          footer: "p-[var(--reddb-spatial-inset-sm)]",
        },
        lg: {
          header: "px-[var(--reddb-spatial-inset-lg)] pt-[var(--reddb-spatial-inset-lg)] pb-[var(--reddb-spatial-inset-sm)]",
          controls: "px-[var(--reddb-spatial-inset-lg)]",
          body: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-md)]",
          footer: "p-[var(--reddb-spatial-inset-md)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type SidebarPanelSpecVariants = VariantProps<typeof sidebarPanelSpec>;

export const SIDEBAR_PANEL_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
