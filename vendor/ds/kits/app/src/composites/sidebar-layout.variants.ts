import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

// Two presentations, two responsive contracts.
//
//   - The panel layout (no rail) is a component placed in a page, so it is
//     container-first: the root is a named size container, and the sidebar
//     and main regions share one line in a 1 : 3 proportion from the
//     container's `3xl` step (48rem, the step the viewport `md` used to be) and
//     stack below it — beside a SplitView pane or inside a Card as on a wide
//     window. The root cannot query its own width, so the regions carry the
//     steps. The gutter is the Density layout tier.
//
//   - The rail layout (a `rail` snippet) is the application's page chrome: a
//     full-height (`min-h-dvh`) frame whose compact presentation is a drawer
//     fixed to the viewport, with a viewport backdrop. Viewport queries are
//     reserved for exactly that, so its `md:`/`max-md:` steps stay. Driving the
//     drawer from container width belongs to split panes, not
//     this layout's.
const SIDE = {
  start: { sidebar: "", content: "" },
  end: { sidebar: "", content: "" },
} as const;

export const sidebarLayout = tv({
  slots: {
    root: "min-w-0 items-start",
    region: "min-w-0",
    // The panel layout's regions: a full line each below the container's
    // `3xl` step, one line in proportion from it.
    sidebar: "min-w-0 basis-full @3xl/sidebar-layout:grow-[1] @3xl/sidebar-layout:basis-0",
    content: "min-w-0 basis-full @3xl/sidebar-layout:grow-[3] @3xl/sidebar-layout:basis-0",
    railRegion: "relative z-[var(--reddb-layer-overlay)] min-h-dvh w-max min-w-0",
    panel: "min-w-0 border-e border-elevation-sunken-border bg-elevation-sunken-surface shadow-elevation-sunken",
    main: "min-w-0 wrap-break-word",
  },
  variants: {
    side: SIDE,
    rail: {
      false: {
        root: "@container/sidebar-layout flex w-full flex-wrap gap-[var(--reddb-spatial-layout-gap-md)]",
      },
      true: {
        root: [
          // Page chrome (see above): the viewport steps below are the frame's.
          "grid min-h-dvh items-stretch gap-0",
          "transition-[grid-template-columns] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-emphasized)] motion-reduce:transition-none",
        ].join(" "),
        panel: [
          "overflow-hidden max-md:fixed max-md:inset-y-0 max-md:z-[var(--reddb-layer-drawer)] max-md:w-[min(20rem,calc(100vw_-_var(--_reddb-sidebar-rail-width,calc(var(--reddb-spatial-control-height-md)+2*var(--reddb-spatial-inset-sm)))))]",
          "max-md:overflow-y-auto max-md:p-[var(--reddb-spatial-inset-sm)]",
          "transition-[transform,opacity] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-emphasized)] motion-reduce:transition-none",
        ].join(" "),
      },
    },
    railOpen: {
      false: {
        railRegion: "w-0 overflow-hidden pointer-events-none md:w-0",
      },
      true: {},
    },
    panelOpen: {
      false: {
        panel: "opacity-0 max-md:pointer-events-none md:w-0 md:overflow-hidden md:pointer-events-none",
      },
      true: { panel: "translate-x-0 opacity-100" },
    },
  },
  compoundVariants: [
    {
      side: "start",
      rail: true,
      railOpen: true,
      class: {
        root: [
          "grid-cols-[auto_minmax(0,1fr)]",
        ].join(" "),
        panel: "max-md:start-[var(--_reddb-sidebar-rail-width,calc(var(--reddb-spatial-control-height-md)+2*var(--reddb-spatial-inset-sm)))]",
        main: "max-md:col-start-2",
      },
    },
    {
      side: "end",
      rail: true,
      railOpen: true,
      class: {
        root: [
          "grid-cols-[minmax(0,1fr)_auto]",
        ].join(" "),
        panel: "max-md:end-[var(--_reddb-sidebar-rail-width,calc(var(--reddb-spatial-control-height-md)+2*var(--reddb-spatial-inset-sm)))]",
        main: "max-md:col-start-1",
      },
    },
    {
      side: "start",
      rail: true,
      railOpen: false,
      class: {
        root: "grid-cols-[0_minmax(0,1fr)]",
        panel: "max-md:start-0",
        main: "max-md:col-start-2",
      },
    },
    {
      side: "end",
      rail: true,
      railOpen: false,
      class: {
        root: "grid-cols-[minmax(0,1fr)_0]",
        panel: "max-md:end-0",
        main: "max-md:col-start-1",
      },
    },
    {
      side: "start",
      rail: true,
      railOpen: true,
      panelOpen: false,
      class: {
        root: "md:grid-cols-[auto_0_minmax(0,1fr)]",
        panel: "-translate-x-full",
      },
    },
    {
      side: "start",
      rail: true,
      railOpen: true,
      panelOpen: true,
      class: {
        root: "md:grid-cols-[auto_minmax(12rem,1fr)_minmax(0,3fr)]",
      },
    },
    {
      side: "end",
      rail: true,
      railOpen: true,
      panelOpen: false,
      class: {
        root: "md:grid-cols-[minmax(0,1fr)_0_auto]",
        panel: "translate-x-full",
      },
    },
    {
      side: "end",
      rail: true,
      railOpen: true,
      panelOpen: true,
      class: {
        root: "md:grid-cols-[minmax(0,3fr)_minmax(12rem,1fr)_auto]",
      },
    },
    {
      side: "start",
      rail: true,
      railOpen: false,
      panelOpen: false,
      class: { root: "md:grid-cols-[0_0_minmax(0,1fr)]" },
    },
    {
      side: "start",
      rail: true,
      railOpen: false,
      panelOpen: true,
      class: { root: "md:grid-cols-[0_minmax(12rem,1fr)_minmax(0,3fr)]" },
    },
    {
      side: "end",
      rail: true,
      railOpen: false,
      panelOpen: false,
      class: { root: "md:grid-cols-[minmax(0,1fr)_0_0]" },
    },
    {
      side: "end",
      rail: true,
      railOpen: false,
      panelOpen: true,
      class: { root: "md:grid-cols-[minmax(0,3fr)_minmax(12rem,1fr)_0]" },
    },
  ],
  defaultVariants: { side: "start", rail: false, railOpen: true, panelOpen: false },
});

export type SidebarLayoutVariants = VariantProps<typeof sidebarLayout>;
export type SidebarSide = NonNullable<SidebarLayoutVariants["side"]>;
export const SIDEBAR_SIDES = Object.keys(SIDE) as readonly SidebarSide[];

/** Page navigation uses one item model for a desktop rail and a mobile bottom bar. */
export const responsiveNavigationLayout = tv({
  slots: {
    root: "grid min-h-dvh min-w-0 grid-cols-[minmax(0,1fr)] pb-[var(--reddb-spatial-control-height-lg)] md:grid-cols-[auto_minmax(0,1fr)] md:pb-0",
    header: "sticky top-0 z-[var(--reddb-layer-sticky)] col-span-full min-w-0",
    rail: "sticky top-[var(--_reddb-navigation-header-height,0px)] hidden h-dvh min-h-0 md:block",
    // The menu scrolls inside it, so its heading and footer toolbar stay in place.
    panel: "sticky top-[var(--_reddb-navigation-header-height,0px)] hidden h-dvh min-h-0 min-w-0 overflow-hidden border-e border-muted bg-elevation-sunken-surface md:flex md:flex-col",
    // The rail's first tile sits inset-sm from the top; the menu's title takes the same line.
    heading: "box-content flex min-h-[var(--reddb-spatial-control-height-lg)] shrink-0 items-center pt-[var(--reddb-spatial-inset-sm)] justify-between gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-sm)]",
    // Title row, bottom panel and main region stack in one column, so the panels never squeeze the rail.
    column: "flex min-h-0 min-w-0 flex-col",
    // The same line as the rail's first tile and the menu's title: no frame row is ever taller than another.
    titlebar: "sticky top-[var(--_reddb-navigation-header-height,0px)] z-[var(--reddb-layer-sticky)] box-content flex min-h-[var(--reddb-spatial-control-height-lg)] shrink-0 items-center gap-[var(--reddb-spatial-gap-md)] bg-background pt-[var(--reddb-spatial-inset-sm)] px-[var(--reddb-spatial-inset-md)]",
    title: "flex min-w-0 flex-1 items-center gap-[var(--reddb-spatial-gap-sm)] overflow-hidden whitespace-nowrap",
    tools: "flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    // A column from `lg`; below it the same content opens as a drawer.
    secondary: "sticky top-[var(--_reddb-navigation-header-height,0px)] hidden h-dvh min-h-0 min-w-0 overflow-y-auto border-s border-muted bg-elevation-sunken-surface lg:flex lg:flex-col",
    // Docks at the foot of the main column from `md`; below it the same content opens as a sheet.
    bottomPanel: "sticky bottom-0 z-[var(--reddb-layer-sticky)] hidden h-[min(38dvh,22rem)] min-h-0 min-w-0 shrink-0 flex-col overflow-y-auto border-t border-muted bg-elevation-sunken-surface md:flex",
    sheet: "max-h-[70dvh] pb-[max(var(--reddb-spatial-inset-md),env(safe-area-inset-bottom))]",
    // `min-h-0`: a frame held to the viewport scrolls inside the region instead of growing past the dock.
    main: "min-h-0 min-w-0 flex-1 p-[var(--reddb-spatial-inset-md)] [&_a]:scroll-mb-[var(--_reddb-navigation-bottom-height,0px)] [&_button]:scroll-mb-[var(--_reddb-navigation-bottom-height,0px)] [&_input]:scroll-mb-[var(--_reddb-navigation-bottom-height,0px)]",
    // Above the phone menu and its scrim: the dock stays visible and reachable while a menu is open.
    bottom: "fixed inset-x-0 bottom-0 z-[var(--reddb-layer-drawer)] md:hidden",
    // The phone menu wears the desktop panel's surface and runs from below the header to the top of the dock.
    phoneMenu: "fixed top-[var(--_reddb-navigation-header-height,0px)] bottom-[var(--_reddb-navigation-bottom-height,0px)] z-[var(--reddb-layer-overlay)] flex w-[min(20rem,calc(100vw_-_var(--reddb-spatial-inset-lg)))] min-h-0 flex-col overflow-hidden bg-elevation-sunken-surface text-foreground shadow-elevation-overlay motion-safe:transition-[translate] motion-safe:duration-[var(--reddb-duration-normal)] motion-safe:ease-entrance md:hidden",
    // Dims the page behind the phone menu and closes it on a tap; it stops at the dock.
    scrim: "fixed inset-x-0 top-0 bottom-[var(--_reddb-navigation-bottom-height,0px)] z-[var(--reddb-layer-overlay)] bg-scrim/60 md:hidden",
    more: "grid gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
    drawer: "max-w-[min(42ch,calc(100vw_-_var(--reddb-spatial-inset-lg)))] pb-[max(var(--reddb-spatial-inset-md),env(safe-area-inset-bottom))]",
    // Fills the menu between its heading and its footer toolbar, and scrolls on its own.
    menu: "min-h-0 min-w-0 flex-1 overflow-y-auto",
    // Permanent commands at the foot of the menu: the same row as SidebarPanel's footer.
    menuFooter: "flex min-w-0 shrink-0 items-center gap-[var(--reddb-spatial-gap-md)] border-t border-muted p-[var(--reddb-spatial-inset-sm)]",
    menuTools: "min-w-0 flex-1",
  },
  variants: {
    header: {true:{root:"grid-rows-[auto_minmax(0,1fr)]"},false:{root:"grid-rows-[minmax(0,1fr)]"}},
    dockable: {true:{},false:{root:"grid-cols-[auto_minmax(0,1fr)] pb-0",rail:"block"}},
    panel: { true: {root: "md:grid-cols-[auto_minmax(13rem,17rem)_minmax(0,1fr)]"}, false: {} },
    secondary: { true: {}, false: {} },
    // The phone menu enters from the rail's edge.
    side: {start: {phoneMenu: "start-0 border-e border-muted motion-safe:starting:-translate-x-full"}, end: {phoneMenu: "end-0 border-s border-muted motion-safe:starting:translate-x-full"}},
  },
  compoundVariants: [
    {side:"end",panel:false,class:{root:"md:grid-cols-[minmax(0,1fr)_auto]",rail:"md:order-3",column:"md:order-1"}},
    {side:"end",panel:true,class:{root:"md:grid-cols-[minmax(0,1fr)_minmax(13rem,17rem)_auto]",rail:"md:order-3",panel:"md:order-2",column:"md:order-1"}},
    // The secondary panel takes the edge opposite the rail, after the main column.
    {side:"start",panel:false,secondary:true,class:{root:"lg:grid-cols-[auto_minmax(0,1fr)_minmax(18rem,24rem)]"}},
    {side:"start",panel:true,secondary:true,class:{root:"lg:grid-cols-[auto_minmax(13rem,17rem)_minmax(0,1fr)_minmax(18rem,24rem)]"}},
    {side:"end",panel:false,secondary:true,class:{root:"lg:grid-cols-[minmax(18rem,24rem)_minmax(0,1fr)_auto]",secondary:"lg:order-0 border-s-0 border-e"}},
    {side:"end",panel:true,secondary:true,class:{root:"lg:grid-cols-[minmax(18rem,24rem)_minmax(0,1fr)_minmax(13rem,17rem)_auto]",secondary:"lg:order-0 border-s-0 border-e"}},
  ],
  defaultVariants: {panel:false,secondary:false,side:"start",dockable:true,header:false},
});
