import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

/**
 * Token-backed chrome arrangement; every appearance axis remains inherited.
 *
 * The header is the container its arrangement answers to, so it collapses
 * inside a frame or a column exactly as it does on a narrow viewport. Each
 * variant switches at a container size: `@3xl` (48rem) holds the Logo and the
 * actions on one row, `@5xl` (64rem) the mega navigation, and `@7xl` (80rem,
 * the Container's own measure) the compact row of destinations.
 */
export const siteHeader = tv({
  slots: {
    root: "@container/site-header w-full border-b border-muted bg-background text-foreground",
    container: [
      "flex flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)]",
      "@3xl/site-header:flex-nowrap @3xl/site-header:gap-[var(--reddb-spatial-gap-lg)]",
      "py-[var(--reddb-spatial-inset-sm)]",
    ].join(" "),
    brand: "flex shrink-0 items-center",
    navigation: "order-3 flex w-full min-w-0 grow justify-center @3xl/site-header:order-none @3xl/site-header:w-auto",
    // While the navigation is collapsed, the actions keep to the trailing edge
    // beside the drawer trigger instead of floating mid-row.
    actions: "ms-auto flex shrink-0 items-center gap-[var(--reddb-spatial-gap-md)]",
    drawerTrigger: "shrink-0",
    // The panel holds the trailing edge: a modal <dialog> keeps the user
    // agent's inset on its start edge unless it is released.
    drawer: "left-auto",
  },
  variants: {
    variant: {
      default: {},
      mega: {
        container: "flex-nowrap",
        navigation: "hidden @5xl/site-header:flex",
        drawerTrigger: "@5xl/site-header:hidden",
      },
      // The row of destinations needs the Container's full measure in every
      // Density; below it the destinations live in the drawer.
      compact: {
        container: "flex-nowrap",
        navigation: "hidden @7xl/site-header:flex",
        actions: "hidden @3xl/site-header:flex",
        drawerTrigger: "@7xl/site-header:hidden",
      },
    },
  },
  defaultVariants: { variant: "default" },
});

export type SiteHeaderVariants = VariantProps<typeof siteHeader>;
