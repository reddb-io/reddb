import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

export const bottomNavigation = tv({
  slots: {
    root: "@container/dock w-full border-t border-muted bg-elevation-sunken-surface pb-[env(safe-area-inset-bottom)] text-foreground",
    face: "inline-flex size-[var(--reddb-spatial-icon-size-md)] items-center justify-center",
    // Sit outside the glyph, which is as small as the badge itself.
    badge: "translate-x-1/2 rtl:-translate-x-1/2 h-[var(--reddb-spatial-icon-size-md)] min-w-[var(--reddb-spatial-icon-size-md)] justify-center rounded-full p-0 numeric",
    list: [
      "m-0 flex list-none items-stretch gap-[var(--reddb-spatial-gap-sm)] overflow-x-auto p-0",
      "px-[var(--reddb-spatial-inset-sm)] @max-lg/dock:gap-0 @max-lg/dock:px-0",
    ].join(" "),
    entry: "min-w-[var(--reddb-spatial-target-min)] flex-1 @max-lg/dock:flex-auto",
    // Keep the selection border against the dock divider. Vertical space
    // belongs inside each target, between its border and its contents.
    item: [
      "h-full min-h-[max(var(--reddb-spatial-control-height-lg),var(--reddb-spatial-target-min))]",
      "justify-center rounded-none border-s-0 border-t-2",
      "px-0 py-[var(--reddb-spatial-inset-sm)] text-center flex-col gap-[var(--reddb-spatial-gap-sm)] text-caption focus-visible:-outline-offset-2",
    ].join(" "),
  },
}, typeRoleMerge);

export type BottomNavigationVariants = VariantProps<typeof bottomNavigation>;
