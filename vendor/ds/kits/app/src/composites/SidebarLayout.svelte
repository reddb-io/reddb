<!--
  The application-specific sidebar arrangement: one named complementary
  landmark and one main region. The region is the page's `<main>` only when no
  ApplicationShell above it already owns that landmark (DESIGN.md,
  "Landmarks"); `main` overrides the default either way. Both contain canonical Base Stacks whose
  rhythm defaults to the Density layout tier; caller content stays
  the caller's. Without a rail it steps on its own width; with a
  rail it is the page's chrome and steps on the viewport (see the variants).
-->
<script lang="ts">
  import type { SidebarLayoutContract, SidebarLayoutHeaderContext } from "../core/contracts/sidebarlayout";
  import { onDestroy, tick, untrack, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Badge, Button, Drawer, Icon, Stack, StatusIndicator, navigationDisclosure, provideNavigationDisclosures, type StackGap } from "@reddb-io/design-system/base";
  import { claimMainLandmark, mainLandmarkOwned } from "./main-landmark";
  import { responsiveNavigationLayout, sidebarLayout, type SidebarSide } from "./sidebar-layout.variants";

  import SidebarRail from "./SidebarRail.svelte";
  import BottomNavigation, { type BottomNavigationItem } from "./BottomNavigation.svelte";
  import NavItem from "../primitives/NavItem.svelte";
  import Toolbar from "./Toolbar.svelte";
  import { sidebarToggleIcon } from "../core/sidebar-panel";
  import { navigationBadge, navigationItems, navigationMarkerLabel, ownsMenu, primaryActivation, type PrimaryNavigationItem } from "./navigation.behavior";

  interface Props extends SidebarLayoutContract, Omit<HTMLAttributes<HTMLDivElement>, "class"> {
    /** Sidebar navigation, filters or other content. In primary navigation mode receives the open section and the close operation; zero-argument snippets remain valid. */
    sidebar?: Snippet<[{ item: PrimaryNavigationItem | undefined; close: () => void }]>;
    /** Global Navbar or other product-wide header. Its disclosures share a scope with contextual menus, so opening one closes the other. In navigation mode it receives `pageTitle` and `tools` to place, and the title row is not drawn; zero-argument snippets remain valid. */
    header?: Snippet<[SidebarLayoutHeaderContext<Snippet>]>;
    /** Where the person is, usually a Breadcrumbs and the page's heading. Navigation mode draws it at the start of the title row, on the menu's top line; with a `header`, the header receives it. */
    pageTitle?: Snippet;
    /** Commands at the end of the title row, such as the toggles of the secondary and bottom panels. With a `header`, the header receives them. */
    tools?: Snippet;
    /** Second surface opposite the rail: a record, a schema, documentation. Navigation mode only; shown while `secondaryPanelOpen`. Receives the close operation. */
    secondaryPanel?: Snippet<[{ close: () => void }]>;
    /** Surface docked under the main region, such as a terminal or a log. Navigation mode only; shown while `bottomPanelOpen`. Receives the close operation. */
    bottomPanel?: Snippet<[{ close: () => void }]>;
    /** Notifies controlled consumers when the secondary panel opens or is dismissed. */
    onsecondarypanelopenchange?: (open: boolean) => void;
    /** Notifies controlled consumers when the bottom panel opens or is dismissed. */
    onbottompanelopenchange?: (open: boolean) => void;
    /** Brand or home mark above the primary navigation rail. The bottom bar leaves it out. */
    railTop?: Snippet;
    /** Optional navigation rail paired with the existing sidebar panel. The track follows its rendered width, including visible rail labels. */
    rail?: Snippet;
    /** Notifies controlled consumers when the built-in drawer dismissal closes the panel. */
    onpanelopenchange?: (open: boolean) => void;
    /** Status or controls that are not plain commands, such as a preferences popover or an update button, at the end of the menu's footer toolbar. Navigation mode only. */
    menuFooterStatus?: Snippet;
    /** Primary caller-owned page content. */
    children?: Snippet;
    /** Extra classes merged onto the layout's root. */
    class?: string;
  }

  let {
    side = "start",
    sidebarLabel = "Sidebar",
    mainId,
    main,
    sidebar,
    navigation,
    header,
    dockable = true,
    currentId,
    navigationLabel = "Main navigation",
    showRailLabels = false,
    railSizing,
    railTop,
    footerNavigation,
    menuHeading = true,
    moreLabel = "More",
    rail,
    railOpen = $bindable(true),
    panelOpen = $bindable(false),
    onpanelopenchange,
    pageTitle,
    tools,
    secondaryPanel,
    secondaryPanelLabel = "Secondary panel",
    secondaryPanelOpen = $bindable(false),
    onsecondarypanelopenchange,
    bottomPanel,
    bottomPanelLabel = "Bottom panel",
    bottomPanelOpen = $bindable(false),
    onbottompanelopenchange,
    menuFooterItems = [],
    menuFooterStatus,
    children,
    gap = "layout-md",
    class: className,
    ...rest
  }: Props = $props();

  // ApplicationShell owns the page's one `<main>` (DESIGN.md, "Landmarks").
  // Context is read once, at setup, as Svelte requires.
  const ownedAbove = mainLandmarkOwned();
  const rendersMain = $derived(main ?? !ownedAbove);
  const regionId = $derived(rendersMain ? (mainId ?? "main-content") : mainId);
  if (untrack(() => main) ?? !ownedAbove) claimMainLandmark();

  let railElement = $state<HTMLElement>();
  let railWidth = $state(0);
  $effect(() => {
    if (!railElement || !rail) return;
    const element = railElement;
    const update = () => (railWidth = element.getBoundingClientRect().width);
    update();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(update);
    observer.observe(element);
    return () => observer.disconnect();
  });
  const hasRail = $derived(rail !== undefined);
  const slots = $derived(sidebarLayout({ side, rail: hasRail, railOpen, panelOpen }));

  provideNavigationDisclosures();
  const disclosure = navigationDisclosure(() => { if(navigation && compact) setPanelOpen(false); });
  onDestroy(() => disclosure?.destroy());
  $effect(() => { if (navigation && compact && panelOpen) untrack(() => disclosure?.open()); });

  const MENU_FIRST_CONTROL = ["input", "a[href]", "button"].map(control => `[data-primary-contextual-menu] ${control}:not(:disabled)`).join(", ");
  const uid = $props.id();
  const menuId = `${uid}-navigation-menu`;
  const moreId = `${uid}-more`;
  const destinations = $derived([...(navigation ?? []), ...(footerNavigation ?? [])]);
  const primaryItems = $derived.by(() => {
    if (!navigation) return [];
    if (rail) throw new Error("SidebarLayout: choose navigation items or a rail snippet, not both");
    const ids = [...destinations, ...menuFooterItems].map(item => item.id);
    if (new Set(ids).size !== ids.length) throw new Error("SidebarLayout navigation and menu tool ids must be unique");
    if (!currentId) throw new Error("SidebarLayout navigation requires currentId");
    // A page reached from the menu toolbar, such as Settings, is no rail or dock destination.
    return navigationItems(destinations, menuFooterItems.some(item => item.id === currentId) ? undefined : currentId);
  });
  let openSectionId = $state<string | undefined>(untrack(() => destinations.find(item => item.id === currentId && ownsMenu(item))?.id));
  let moreOpen = $state(false);
  let compact = $state(false);
  let navigationElement = $state<HTMLElement>();
  let headerElement = $state<HTMLElement>();
  let headerHeight = $state(0);
  let bottomElement = $state<HTMLElement>();
  let bottomHeight = $state(0);
  const section = $derived(primaryItems.find(item => item.id === openSectionId && ownsMenu(item)));
  const overflowItems = $derived(primaryItems.length > 5 ? primaryItems.slice(4) : []);
  const railItems = $derived(primaryItems.map(item => ({...item,expanded:ownsMenu(item) ? section?.id === item.id : undefined,controls:ownsMenu(item) ? menuId : undefined})));
  const mainItems = $derived(overflowItems.length ? primaryItems.slice(0,4) : primaryItems);
  let narrow = $state(false);
  const secondaryInline = $derived(secondaryPanel !== undefined && secondaryPanelOpen && !narrow);
  const frame = $derived(responsiveNavigationLayout({side, dockable, header:header!==undefined, panel:section !== undefined, secondary:secondaryInline}));
  const secondaryId = `${uid}-secondary-panel`;
  const bottomId = `${uid}-bottom-panel`;
  const bottomItems = $derived.by((): readonly BottomNavigationItem[] => {
    const entries = mainItems.map(item => ({...item, expanded:ownsMenu(item) ? panelOpen && !moreOpen && section?.id === item.id : undefined, controls:ownsMenu(item) ? menuId : undefined, onselect:(event?: MouseEvent) => activate(item, event)}));
    if (!overflowItems.length) return entries;
    const badge = overflowItems.reduce((total,item) => total + (typeof item.badge === "number" ? item.badge : 0),0);
    return [...entries,{id:moreId,label:moreLabel,fallback:"···",expanded:panelOpen && moreOpen,controls:menuId,badge:badge || undefined,onselect:(event?: MouseEvent) => {rememberOpener(event); moreOpen=true; setPanelOpen(true);}}];
  });
  const bottomCurrent = $derived(mainItems.some(item => item.id === currentId) ? currentId : overflowItems.some(item => item.id === currentId) ? moreId : undefined);
  const menuTitle = $derived(moreOpen ? moreLabel : section?.label ?? sidebarLabel);

  function setPanelOpen(next: boolean): void {
    if (panelOpen === next) return;
    panelOpen = next;
    onpanelopenchange?.(next);
  }

  function setSecondaryOpen(next: boolean): void {
    if (secondaryPanelOpen === next) return;
    secondaryPanelOpen = next;
    onsecondarypanelopenchange?.(next);
  }

  function setBottomOpen(next: boolean): void {
    if (bottomPanelOpen === next) return;
    bottomPanelOpen = next;
    onbottompanelopenchange?.(next);
  }

  // On a phone one surface shows at a time: opening a sheet or drawer closes the others.
  $effect(() => { if (compact && panelOpen) untrack(() => { setSecondaryOpen(false); setBottomOpen(false); }); });
  $effect(() => { if (compact && secondaryPanelOpen) untrack(() => { setPanelOpen(false); setBottomOpen(false); }); });
  $effect(() => { if (compact && bottomPanelOpen) untrack(() => { setPanelOpen(false); setSecondaryOpen(false); }); });

  // The dock or rail destination that last opened the phone menu: focus goes back to it on close.
  let menuOpener: HTMLElement | undefined;
  function rememberOpener(event?: MouseEvent): void {
    // An overflow entry inside the menu hands the menu on; the dock's More keeps the return.
    if (event?.currentTarget instanceof HTMLElement && !event.currentTarget.closest("[data-primary-navigation-drawer]")) menuOpener = event.currentTarget;
  }

  function activate(item: PrimaryNavigationItem, event?: MouseEvent): void {
    if (item.disabled) return;
    rememberOpener(event);
    item.onselect?.();
    moreOpen = false;
    const next = primaryActivation(item, currentId, !compact && section?.id === item.id, event);
    if (next === "leave") return;
    if (next === "toggle") closeNavigation();
    else if (next === "close") {openSectionId=undefined; setPanelOpen(false);}
    else {
      openSectionId=item.id; setPanelOpen(true);
      if (compact) void tick().then(() => panelOpen && document.getElementById(menuId)?.querySelector<HTMLElement>(MENU_FIRST_CONTROL)?.focus());
    }
  }

  // The phone menu is not a modal dialog: the dock stays above it and keeps working,
  // so the page behind it, and nothing else, is held still and taken out of reach.
  const phoneMenuOpen = $derived(compact && panelOpen);
  $effect(() => {
    if (!phoneMenuOpen) return;
    const html = document.documentElement;
    const overflow = html.style.overflow;
    html.style.overflow = "hidden";
    const escape = (event: KeyboardEvent) => { if (event.key === "Escape" && !event.defaultPrevented) { event.preventDefault(); closeNavigation(); } };
    window.addEventListener("keydown", escape);
    return () => {
      html.style.overflow = overflow;
      window.removeEventListener("keydown", escape);
      // Focus that sat in the menu returns to the destination that opened it.
      void tick().then(() => { if (menuOpener?.isConnected && (document.activeElement === document.body || document.activeElement === null)) menuOpener.focus(); });
    };
  });

  function closeNavigation(): void {
    setPanelOpen(false);
    moreOpen = false;
    if (!compact) openSectionId = undefined;
  }

  function closeAfterDestination(event: MouseEvent): void {
    if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    const anchor = event.target instanceof Element ? event.target.closest("a[href]") : null;
    if (anchor && anchor.getAttribute("target") !== "_blank" && !anchor.hasAttribute("download")) setPanelOpen(false);
  }

  let previousCurrentId = $state(untrack(() => currentId));
  $effect(() => {
    if (!navigation || currentId === previousCurrentId) return;
    previousCurrentId = currentId;
    openSectionId = destinations.find(item => item.id === currentId && ownsMenu(item))?.id;
    moreOpen = false;
    setPanelOpen(false);
  });

  $effect(() => {
    if (!headerElement) return;
    const element=headerElement;
    const measure=() => {headerHeight=element.getBoundingClientRect().height;};
    measure();
    if(typeof ResizeObserver === "undefined") return;
    const observer=new ResizeObserver(measure); observer.observe(element);
    return () => observer.disconnect();
  });

  $effect(() => {
    if (!bottomElement || !navigation) return;
    const element=bottomElement;
    const measure = () => { const height=element.getBoundingClientRect().height; if(height) bottomHeight=height; };
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  });

  $effect(() => {
    if (!navigation || typeof matchMedia !== "function") return;
    const step = getComputedStyle(document.documentElement).getPropertyValue("--reddb-breakpoint-md").trim();
    const query = matchMedia(`(max-width: calc(${step} - 0.02px))`);
    compact = query.matches;
    const resize = () => {
      const wasOpen=panelOpen;
      compact=query.matches; setPanelOpen(false); moreOpen=false;
      if (wasOpen && !compact) void tick().then(() => [...navigationElement?.querySelectorAll<HTMLElement>("[data-primary-navigation-rail] [data-sidebar-rail-item]") ?? []].find(element => element.dataset.sidebarRailItem === (openSectionId ?? currentId))?.focus());
    };
    const back = () => {setPanelOpen(false); moreOpen=false;};
    query.addEventListener("change",resize);
    window.addEventListener("popstate",back);
    return () => {query.removeEventListener("change",resize); window.removeEventListener("popstate",back);};
  });

  // The secondary panel needs room beside the menu and the main region: below `lg` it is a drawer.
  $effect(() => {
    if (!navigation || !secondaryPanel || typeof matchMedia !== "function") return;
    const step = getComputedStyle(document.documentElement).getPropertyValue("--reddb-breakpoint-lg").trim();
    const query = matchMedia(`(max-width: calc(${step} - 0.02px))`);
    narrow = query.matches;
    const resize = () => {narrow = query.matches;};
    query.addEventListener("change",resize);
    return () => query.removeEventListener("change",resize);
  });

  function closePanel(): void {
    if (!panelOpen) return;
    panelOpen = false;
    onpanelopenchange?.(false);
  }

  function handleWindowKeydown(event: KeyboardEvent): void {
    if (hasRail && event.key === "Escape") closePanel();
  }
</script>

<svelte:window onkeydown={handleWindowKeydown} />

{#snippet sidebarRegion()}
  <aside
    aria-label={sidebarLabel}
    class={hasRail ? slots.panel() : slots.region({ class: slots.sidebar() })}
    data-sidebar-layout-region="sidebar"
    inert={hasRail && !panelOpen}
    data-mobile-presentation={hasRail ? "drawer" : undefined}
    data-state={hasRail ? (panelOpen ? "open" : "closed") : undefined}
  >
    <Stack {gap}>{@render sidebar?.({ item: undefined, close: closePanel })}</Stack>
  </aside>
{/snippet}

{#snippet railRegion()}
  <div bind:this={railElement} class={slots.railRegion()} data-sidebar-layout-region="rail" hidden={!railOpen}>
    {@render rail?.()}
  </div>
{/snippet}

{#snippet drawerBackdrop()}
  <!-- Viewport-fixed drawer chrome (rail layout only): its `md:` step is the
       page chrome's, the one place a Kit may query the viewport. -->
  {#if hasRail && panelOpen}
    <button
      type="button"
      aria-label="Close sidebar panel"
      data-sidebar-drawer-backdrop
      class="fixed inset-0 z-[var(--reddb-layer-overlay)] bg-state-strong md:hidden"
      onclick={closePanel}
    ></button>
  {/if}
{/snippet}

{#snippet mainRegion()}
  <svelte:element
    this={rendersMain ? "main" : "div"}
    id={regionId}
    tabindex={regionId ? -1 : undefined}
    class={hasRail ? slots.main() : slots.region({ class: slots.content() })}
    data-sidebar-layout-region="main"
  >
    <Stack {gap}>{@render children?.()}</Stack>
  </svelte:element>
{/snippet}

{#snippet menuHead(title: string)}
  <div class={frame.heading()} data-primary-navigation-menu-heading>
    <h2 class="m-0 min-w-0 truncate text-heading">{title}</h2>
    <Button variant="ghost" size="sm" aria-label={`Close ${title}`} onclick={closeNavigation}><Icon icon={sidebarToggleIcon(true)} size="sm" class="rtl:-scale-x-100" /></Button>
  </div>
{/snippet}

{#snippet menuFooter()}
  <!-- The menu's permanent commands: a destination among them closes the phone menu like any other. -->
  {#if menuFooterItems.length || menuFooterStatus}
    <!-- svelte-ignore a11y_no_static_element_interactions, a11y_click_events_have_key_events -->
    <div class={frame.menuFooter()} onclick={closeAfterDestination} data-primary-navigation-menu-footer>
      {#if menuFooterItems.length}<Toolbar appearance="plain" overflow="collapse" label={`${navigationLabel} tools`} items={menuFooterItems} {moreLabel} class={frame.menuTools()} />{/if}
      {@render menuFooterStatus?.()}
    </div>
  {/if}
{/snippet}

{#snippet contextualMenu()}
  <!-- Links inside the caller's menu close the mobile drawer after a normal activation. -->
  <!-- svelte-ignore a11y_no_static_element_interactions, a11y_click_events_have_key_events -->
  <div class={frame.menu()} onclick={closeAfterDestination} data-primary-contextual-menu>
    {@render sidebar?.({item:section,close:closeNavigation})}
  </div>
{/snippet}

{#if navigation}
  <div
    bind:this={navigationElement}
    {...(rest as Record<string,unknown>)}
    data-sidebar-layout
    data-sidebar-layout-mode="navigation"
    data-side={side}
    class={frame.root({class:className})}
    style:--_reddb-navigation-bottom-height={dockable && compact && bottomHeight ? `${bottomHeight}px` : "0px"}
    style:--_reddb-navigation-header-height={`${headerHeight}px`}
    style:padding-bottom={dockable && compact && bottomHeight ? `${bottomHeight}px` : undefined}
  >
    {#if header}<div bind:this={headerElement} class={frame.header()} inert={phoneMenuOpen} data-primary-navigation-header>{@render header({pageTitle, tools})}</div>{/if}
    <div class={frame.rail()} style:height={`calc(var(--_reddb-navigation-frame-height,100dvh) - ${headerHeight}px)`} inert={phoneMenuOpen} data-primary-navigation-rail>
      <SidebarRail
        {...railSizing}
        label={navigationLabel}
        showLabels={showRailLabels}
        items={railItems.slice(0, navigation.length)}
        footerItems={railItems.slice(navigation.length)}
        top={railTop}
        {currentId}
        onselect={(id, event) => {const item=primaryItems.find(item=>item.id===id); if(item) activate(item, event);}}
      />
    </div>
    {#if !compact && section}
      <aside id={menuId} aria-label={section.label} class={frame.panel()} style:height={`calc(var(--_reddb-navigation-frame-height,100dvh) - ${headerHeight}px)`} data-primary-navigation-panel>
        {#if menuHeading}{@render menuHead(section.label)}{/if}
        {@render contextualMenu()}
        {@render menuFooter()}
      </aside>
    {/if}
    <div class={frame.column()} inert={phoneMenuOpen} data-primary-navigation-column>
      {#if !header && (pageTitle || tools)}
        <div class={frame.titlebar()} data-primary-navigation-titlebar>
          <div class={frame.title()} data-primary-navigation-title>{@render pageTitle?.()}</div>
          {#if tools}<div class={frame.tools()} data-primary-navigation-tools>{@render tools()}</div>{/if}
        </div>
      {/if}
      <svelte:element this={rendersMain ? "main" : "div"} id={regionId} tabindex={regionId ? -1 : undefined} class={frame.main()} data-sidebar-layout-region="main">
        <Stack {gap}>{@render children?.()}</Stack>
      </svelte:element>
      {#if bottomPanel && bottomPanelOpen && !compact}
        <section id={bottomId} aria-label={bottomPanelLabel} class={frame.bottomPanel()} data-primary-navigation-bottom-panel>{@render bottomPanel({close:() => setBottomOpen(false)})}</section>
      {/if}
    </div>
    {#if secondaryPanel && secondaryInline}
      <aside inert={phoneMenuOpen} id={secondaryId} aria-label={secondaryPanelLabel} class={frame.secondary()} style:height={`calc(var(--_reddb-navigation-frame-height,100dvh) - ${headerHeight}px)`} data-primary-navigation-secondary-panel>{@render secondaryPanel({close:() => setSecondaryOpen(false)})}</aside>
    {/if}
    {#if secondaryPanel && narrow}
      <Drawer id={secondaryId} side={side === "start" ? "right" : "left"} title={secondaryPanelLabel} bind:open={() => secondaryPanelOpen, setSecondaryOpen} class={frame.drawer()} data-primary-navigation-secondary-drawer>
        {@render secondaryPanel({close:() => setSecondaryOpen(false)})}
      </Drawer>
    {/if}
    {#if bottomPanel && compact}
      <Drawer id={bottomId} side="bottom" title={bottomPanelLabel} bind:open={() => bottomPanelOpen, setBottomOpen} class={frame.sheet()} data-primary-navigation-bottom-sheet>
        {@render bottomPanel({close:() => setBottomOpen(false)})}
      </Drawer>
    {/if}
    {#if phoneMenuOpen}
      <!-- Before the dock in reading order: Tab moves from the menu to the dock, which stays above it. -->
      <button type="button" tabindex="-1" aria-label={`Close ${menuTitle}`} class={frame.scrim()} onclick={closeNavigation} data-primary-navigation-scrim></button>
      <aside id={menuId} aria-label={menuTitle} class={frame.phoneMenu()} data-state="open" data-primary-navigation-drawer>
        {@render menuHead(menuTitle)}
        {#if moreOpen}
          <div class={frame.menu()} data-primary-contextual-menu>
          <nav aria-label={moreLabel} class={frame.more()}>
            {#each overflowItems as item (item.id)}
              {#snippet glyph()}{#if item.icon}<Icon icon={item.icon} size="md" color="current" aria-hidden="true" />{/if}{/snippet}
              {#snippet markers()}
                {#if item.badge !== undefined}<Badge tone={item.badgeTone ?? "neutral"} aria-hidden="true">{navigationBadge(item.badge)}</Badge>{/if}
                {#if item.status}<StatusIndicator label={item.status.label} tone={item.status.tone} showLabel={false} aria-hidden="true" />{/if}
              {/snippet}
              <NavItem label={item.label} aria-label={navigationMarkerLabel(item,item.label)} href={item.href} current={item.id === currentId} disabled={item.disabled} icon={item.icon ? glyph : undefined} trailing={markers} data-primary-overflow-item={item.id} onclick={(event: MouseEvent) => activate(item, event)} />
            {/each}
          </nav>
          </div>
        {:else}{@render contextualMenu()}{/if}
        {@render menuFooter()}
      </aside>
    {/if}
    {#if dockable}
      <div bind:this={bottomElement} class={frame.bottom()} data-primary-navigation-bottom>
        <BottomNavigation label={navigationLabel} items={bottomItems} currentId={bottomCurrent} />
      </div>
    {/if}
  </div>
{:else}

<div
  {...(rest as Record<string, unknown>)}
  data-sidebar-layout
  style:--_reddb-sidebar-rail-width={hasRail && railWidth ? `${railWidth}px` : undefined}
  data-side={side}
  data-sidebar-layout-mode={hasRail ? "rail-panel" : "panel"}
  data-rail-open={hasRail ? railOpen : undefined}
  data-panel-open={hasRail ? panelOpen : undefined}
  class={slots.root({ class: className })}
>
  {#if side === "start"}
    {#if hasRail}{@render railRegion()}{/if}
    {@render drawerBackdrop()}
    {@render sidebarRegion()}
    {@render mainRegion()}
  {:else}
    {@render mainRegion()}
    {@render sidebarRegion()}
    {@render drawerBackdrop()}
    {#if hasRail}{@render railRegion()}{/if}
  {/if}
</div>

{/if}
