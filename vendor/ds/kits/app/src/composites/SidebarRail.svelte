<!-- A compact, externally selected application/workspace rail with roving focus. -->
<script module lang="ts">
  import { face, nameOf, observeRailLabels } from "../core/sidebar-rail";
  import type { SidebarRailItem } from "../core/sidebar-rail";
  export type { SidebarRailItem } from "../core/sidebar-rail";
</script>

<script lang="ts">
  import { sidebarRailSizing, sidebarRailStyle } from "../core/sidebar-rail-sizing";
  import type { SidebarRailContract } from "../core/contracts/sidebarrail";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Badge, Button, Divider, Icon, Indicator, StatusIndicator, Tooltip } from "@reddb-io/design-system/base";
  import { navigationBadge, navigationMarkerLabel } from "./navigation.behavior";
  import { sidebarRail, sidebarRailGlyphClass, sidebarRailItemClass } from "./sidebar-rail.variants";

  interface Props extends SidebarRailContract, Omit<HTMLAttributes<HTMLElement>, "class" | "onselect"> {
    /** Emits the chosen identity without retaining organization state. Prevent the event to keep a link from navigating. */
    onselect?: (id: string, event: MouseEvent) => void;
    /** Brand or home control placed above the roving item collection. */
    top?: Snippet;
    /** Account control placed below the roving item collection. */
    bottom?: Snippet;
    /** Extra classes merged onto the navigation landmark. */
    class?: string;
  }

  let {
    label,
    items,
    footerItems = [],
    currentId,
    onselect,
    top,
    bottom,
    showLabels = false,
    size = "md",
    indicator = "bar",
    itemSize, itemAspect, iconSize, itemGap, labelGap, railWidth, railPadding, labelSize, style,
    class: className,
    ...rest
  }: Props = $props();

  const all = $derived([...items, ...footerItems]);

  function initialFocusIndex(): number {
    const selected = all.findIndex((item) => item.id === currentId && !item.disabled);
    if (selected >= 0) return selected;
    const first = all.findIndex((item) => !item.disabled);
    return Math.max(first, 0);
  }

  let focusIndex = $state(initialFocusIndex());
  let rail = $state<HTMLElement>();
  let labelsFit = $state(true);
  // All labels or none: a rail too short for its labelled tiles draws icons alone.
  const labelled = $derived(showLabels && labelsFit);
  const sizing = $derived(sidebarRailSizing({ itemSize, itemAspect, iconSize, itemGap, labelGap, railWidth, railPadding, labelSize }, labelled));
  const styles = $derived(sidebarRail({ size, indicator, labelled }));

  $effect(() => {
    if (!rail || !showLabels) return;
    void all.length;
    labelsFit = true;
    return observeRailLabels(rail, (fit) => { labelsFit = fit; });
  });

  $effect(() => {
    if (all[focusIndex] && !all[focusIndex]?.disabled) return;
    focusIndex = initialFocusIndex();
  });

  function controls(rail: HTMLElement): HTMLElement[] {
    return [...rail.querySelectorAll<HTMLElement>('[data-sidebar-rail-item]:not(:disabled):not([aria-disabled="true"])')];
  }

  function focusControl(event: KeyboardEvent): void {
    if (!(event.target instanceof HTMLElement) || !event.target.dataset.sidebarRailItem) {
      return;
    }

    const available = controls(event.currentTarget as HTMLElement);
    const current = available.indexOf(event.target);
    if (current < 0) return;

    let next: number | undefined;
    if (event.key === "ArrowDown") next = (current + 1) % available.length;
    if (event.key === "ArrowUp") next = (current - 1 + available.length) % available.length;
    if (event.key === "Home") next = 0;
    if (event.key === "End") next = available.length - 1;
    if (next === undefined) return;

    event.preventDefault();
    const control = available[next]!;
    focusIndex = Number(control.dataset.sidebarRailIndex);
    control.focus();
  }

  function rememberFocusedControl(event: FocusEvent): void {
    if (!(event.target instanceof HTMLElement) || !event.target.dataset.sidebarRailItem) {
      return;
    }
    focusIndex = Number(event.target.dataset.sidebarRailIndex);
  }
</script>

{#snippet entry(item: SidebarRailItem, index: number, divided: boolean)}
  <li data-sidebar-rail-entry class={styles.entry()}>
    {#if item.separatorBefore && divided}<Divider data-sidebar-rail-divider class={styles.divider()} />{/if}
    {#snippet itemFace()}
      {#if item.icon}<Icon icon={item.icon} size="lg" aria-hidden="true" data-sidebar-rail-glyph class={sidebarRailGlyphClass(styles, item.id === currentId)} style={sidebarRailStyle(sizing.glyph)} />
      {:else}<span aria-hidden="true" data-sidebar-rail-glyph class={styles.fallback({ class: styles.glyph() })} style={sidebarRailStyle(sizing.label)}>{face(item)}</span>{/if}
    {/snippet}
    <Tooltip content={navigationMarkerLabel(item, item.label)} disabled={item.disabled}>
      {#snippet child({ props })}
        <Button
          {...props}
          variant="ghost"
          href={item.href}
          aria-label={navigationMarkerLabel(item, nameOf(item, labelled))}
          disabled={item.disabled}
          tabindex={!item.disabled && index === focusIndex ? 0 : -1}
          aria-pressed={item.href ? undefined : item.id === currentId}
          aria-current={item.href && item.id === currentId ? "page" : undefined}
          aria-expanded={item.expanded}
          aria-controls={item.controls}
          data-sidebar-rail-item={item.id}
          data-sidebar-rail-index={index}
          class={sidebarRailItemClass(styles, item.id === currentId)}
          style={[props.style, sidebarRailStyle(sizing.item)].filter(Boolean).join(";") || undefined}
          onclick={(event: MouseEvent) => onselect?.(item.id, event)}
        >
      <!-- Read the destination before its decorative face and notification. -->
      {#if labelled}<span data-sidebar-rail-label class={styles.label()} style={sidebarRailStyle(sizing.label)}>{item.label}</span>{/if}
      <span data-sidebar-rail-face class={styles.face()} style={sidebarRailStyle(sizing.face)}>
      {#if item.badge !== undefined || item.status}
        <Indicator class={styles.badgeAnchor()}>
          {#snippet marker()}{#if item.badge !== undefined}<Badge tone={item.badgeTone ?? "neutral"} variant="filled" class={styles.badge()} aria-hidden="true">{navigationBadge(item.badge)}</Badge>{/if}{/snippet}
          <Indicator position="bottom-end" class={styles.statusAnchor()}>
            {#snippet marker()}{#if item.status}<StatusIndicator label={item.status.label} tone={item.status.tone} showLabel={false} aria-hidden="true" />{/if}{/snippet}
            {@render itemFace()}
          </Indicator>
        </Indicator>
      {:else}{@render itemFace()}{/if}
      </span>
        </Button>
      {/snippet}
    </Tooltip>
  </li>
{/snippet}

<nav
  {...rest}
  aria-label={label}
  data-sidebar-rail
  data-size={size}
  data-indicator={indicator}
  style={[style, sidebarRailStyle(sizing.root)].filter(Boolean).join(";") || undefined}
  bind:this={rail}
  data-sidebar-rail-labels={labelled ? "" : undefined}
  class={styles.root({ class: className })}
  onkeydown={focusControl}
  onfocusin={rememberFocusedControl}
>
  {#if top}
    <div data-sidebar-rail-region="top" class={styles.region()} style={sidebarRailStyle(sizing.list)}>
      {@render top()}
    </div>
  {/if}

  <div data-sidebar-rail-region="middle" class={styles.region({ class: styles.middle() })}>
    <ul data-sidebar-rail-items class={styles.list()} style={sidebarRailStyle(sizing.list)}>
      {#each items as item, index (item.id)}
        {@render entry(item, index, index > 0)}
      {/each}
    </ul>
  </div>

  {#if footerItems.length || bottom}
    <div data-sidebar-rail-region="bottom" class={styles.region()} style={sidebarRailStyle(sizing.list)}>
      {#if footerItems.length}
        <Divider data-sidebar-rail-divider />
        <ul data-sidebar-rail-footer class={styles.list()} style={sidebarRailStyle(sizing.list)}>
          {#each footerItems as item, index (item.id)}{@render entry(item, items.length + index, index > 0)}{/each}
        </ul>
      {/if}
      {@render bottom?.()}
    </div>
  {/if}
</nav>
