// Generated from packages/catalogue/specs/app/page-frame.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const pageFrameSpec = tv({
  slots: {
    root: "flex flex-col px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-lg)] min-w-0 w-full text-foreground",
    inner: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)] min-w-0 w-full",
    header: "pb-[var(--reddb-spatial-inset-md)] border-b border-muted",
    body: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)] min-w-0",
    main: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)] min-w-0",
    aside: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)] min-w-0",
  },
  variants: {
    layout: {
      settings: {
        inner: "gap-[var(--reddb-spatial-layout-gap-md)]",
        body: "gap-[var(--reddb-spatial-layout-gap-md)]",
      },
      list: {
        inner: "gap-[var(--reddb-spatial-layout-gap-md)]",
        body: "gap-[var(--reddb-spatial-layout-gap-md)]",
      },
      dashboard: {
        root: "px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-md)]",
        inner: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        body: "gap-[var(--reddb-spatial-layout-gap-sm)]",
        main: "gap-[var(--reddb-spatial-layout-gap-sm)]",
      },
      detail: {
        inner: "gap-[var(--reddb-spatial-layout-gap-md)]",
        body: "grid gap-[var(--reddb-spatial-layout-gap-md)]",
      },
    },
  },
  defaultVariants: {
    layout: "settings",
  },
});

export type PageFrameSpecVariants = VariantProps<typeof pageFrameSpec>;

export const PAGE_FRAME_SPEC_LAYOUT_OPTIONS = ["settings", "list", "dashboard", "detail"] as const;
