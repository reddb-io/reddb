<script lang="ts">
  import type { SidebarPanelContract } from "../core/contracts/sidebarpanel";
  import { setContext, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Badge, Button, CONTROL_SIZE_CONTEXT, Icon, ScrollArea, StatusIndicator, getQuietDefaults, quietControl } from "@reddb-io/design-system/base";
  import { panelWidth, resizePanel, sidebarPanelSurface, sidebarToggleIcon } from "../core/sidebar-panel";
  import { navigationBadge, navigationMarkerLabel, type NavigationStatus } from "./navigation.behavior";
  import Toolbar from "./Toolbar.svelte";
  import { sidebarPanel } from "./sidebar-panel.variants";

  interface Props extends SidebarPanelContract, Omit<HTMLAttributes<HTMLElement>, keyof SidebarPanelContract | "class" | "title" | "children"> {
    /** Optional close action. No close control is rendered without it. A custom toolbar replaces it. */
    ondismiss?: () => void;
    /** Replaces the complete contextual toolbar, including built-in Back and Close controls. */
    toolbar?: Snippet;
    /** Header actions, such as New conversation or an overflow menu. */
    actions?: Snippet;
    /** Search, filters or other controls below the heading, outside the scrolling body. */
    controls?: Snippet;
    /** Caller-owned links, rich rows and labelled groups. */
    children?: Snippet;
    /** Optional persistent account or supporting content below the scrolling body. */
    footer?: Snippet;
    /** Short reading beside the footer commands, such as a result count. */
    footerStatus?: Snippet;
    /** Extra classes merged onto the panel, including its application-owned height constraint. */
    class?: string;
  }
  let { title, eyebrow, titleHidden = false, size = "md", resizable = false, surface, badge, badgeLabel, badgeTone = "neutral", status, headingLevel = 2, backHref, backLabel = "Back", ondismiss, toolbar, actions, headerItems = [], footerItems = [], moreLabel = "More", controls, children, footer, footerStatus, class: className, ...rest }: Props = $props();
  const contentId = $props.id();
  let collapsed = $state(false);
  let width = $state<number>(panelWidth.initial);
  const resize = resizePanel(next => width = next);
  const region = getQuietDefaults();
  const styles = $derived(sidebarPanel({ size, surface: sidebarPanelSurface(surface, region?.theme), controlsFirst: titleHidden && !actions && !headerItems.length && badge === undefined && !status }));
  // Controls inside a SidebarPanel toolbar, header actions, filters, or footer default to compact `sm`.
  setContext(CONTROL_SIZE_CONTEXT, "sm");
</script>

{#snippet panel()}
  <section {...rest} data-sidebar-panel data-size={size} aria-label={navigationMarkerLabel({ badge, badgeLabel, status }, title)} class={styles.root({ class: className })}>
    {#if toolbar || backHref || ondismiss}
      <div data-sidebar-panel-toolbar class={styles.toolbar()}>
        {#if toolbar}{@render toolbar()}
        {:else}
          {#if backHref}<Button href={backHref} variant="ghost" size="sm">{backLabel}</Button>{:else}<span></span>{/if}
          {#if ondismiss}<Button variant="ghost" size="sm" aria-label={`Close ${title}`} onclick={ondismiss}>Close</Button>{/if}
        {/if}
      </div>
    {/if}
    <div class={styles.header()}>
      <div class={styles.lead()}>
        <div class="flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
          <svelte:element this={`h${headingLevel}`} data-sidebar-panel-title class={titleHidden ? "sr-only" : styles.title()}>{title}</svelte:element>
          {#if badge !== undefined}<Badge tone={badgeTone} variant="filled" role="img" aria-label={badgeLabel ?? `${badge} notifications`}>{navigationBadge(badge)}</Badge>{/if}
          {#if status}<StatusIndicator label={status.label} tone={status.tone} showLabel={false} />{/if}
        </div>
        {#if eyebrow && !titleHidden}<p data-sidebar-panel-eyebrow class={styles.eyebrow()}>{eyebrow}</p>{/if}
      </div>
      {#if actions || headerItems.length}
        <div data-sidebar-panel-actions class={styles.actions()}>
          {@render actions?.()}
          {#if headerItems.length}<Toolbar appearance="plain" label={`${title} commands`} items={headerItems} {moreLabel} class={styles.headerTools()} />{/if}
        </div>
      {/if}
    </div>
    {#if controls}<div data-sidebar-panel-controls class={styles.controls()}>{@render controls()}</div>{/if}
    <ScrollArea label={`${title} items`} variant="plain" class={styles.body()}>{@render children?.()}</ScrollArea>
    {#if footer || footerStatus || footerItems.length}
      <div data-sidebar-panel-footer class={styles.footer()}>
        {#if footerStatus || footerItems.length}
          <div class={styles.footerRow()}>
            {#if footerItems.length}<Toolbar appearance="plain" overflow="collapse" label={`${title} tools`} items={footerItems} {moreLabel} class={styles.footerTools()} />{/if}
            {@render footerStatus?.()}
          </div>
        {/if}
        {@render footer?.()}
      </div>
    {/if}
  </section>
{/snippet}

{#if resizable}
  <div data-sidebar-dock class={styles.dock()} style:width={collapsed ? undefined : `${width}px`}>
    <div id={contentId} class={styles.content()} hidden={collapsed}>{@render panel()}</div>
    <div class={styles.edge()}>
      <button
        type="button"
        data-sidebar-toggle
        class={quietControl({ ink: "muted", class: styles.toggle() })}
        aria-label={`${collapsed ? "Show" : "Hide"} ${title}`}
        aria-expanded={!collapsed}
        aria-controls={contentId}
        onclick={() => collapsed = !collapsed}
      >
        <span class={styles.tab()} aria-hidden="true">
          <Icon icon={sidebarToggleIcon(!collapsed)} size="sm" class={styles.toggleIcon()} />
        </span>
      </button>
      {#if !collapsed}
        <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions (ARIA window splitter) -->
        <div
          role="separator"
          tabindex="0"
          class={styles.grip()}
          aria-label={`Resize ${title}`}
          aria-controls={contentId}
          aria-orientation="vertical"
          aria-valuemin={panelWidth.min}
          aria-valuemax={panelWidth.max}
          aria-valuenow={width}
          aria-valuetext={`${width} px`}
          onpointerdown={e => { if (e.button === 0) resize.start(e.currentTarget, e.pointerId, e.clientX, width); }}
          onpointermove={e => resize.move(e.pointerId, e.clientX)}
          onlostpointercapture={e => resize.end(e.pointerId)}
          ondblclick={() => width = panelWidth.initial}
          onkeydown={e => { if (resize.key(e.currentTarget, e.key, width)) e.preventDefault(); }}
        ></div>
      {/if}
    </div>
  </div>
{:else}
  {@render panel()}
{/if}
