import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const sidebarNavigation = tv({
  slots: {
    root: "flex w-full flex-col border-elevation-sunken-border bg-elevation-sunken-surface text-foreground shadow-elevation-sunken",
    heading: "text-eyebrow uppercase text-ink-muted mb-[var(--reddb-spatial-gap-sm)] not-first:mt-[var(--reddb-spatial-inset-sm)]",
    toolbar: "flex min-w-0 items-center justify-between gap-[var(--reddb-spatial-gap-sm)] border-b border-muted pb-[var(--reddb-spatial-inset-sm)] mb-[var(--reddb-spatial-layout-gap-sm)]",
    list: "m-0 flex list-none flex-col gap-[var(--reddb-spatial-gap-sm)] p-0",
    item: "min-h-[var(--reddb-spatial-control-height-md)]",
  },
  variants: { grouped: { true: { list: "border-s border-muted" } } },
}, typeRoleMerge);

export type SidebarNavigationVariants = VariantProps<typeof sidebarNavigation>;
