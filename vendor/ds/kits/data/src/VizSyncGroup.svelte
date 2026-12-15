<!--
  Linked multi-chart coordination container (ADR 0065).
  Synchronizes crosshairs, brush-to-zoom ranges, legend focus, categorical
  cross-filters, Pin A -> Compare B anchors, and analytical scale modes across
  all descendant charts without manual callback plumbing.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import { quietControl } from "@reddb-io/design-system/base";
  import { chartActionTarget } from "./internal/frame-control-classes";
  import { createVizSyncStore, provideVizSync, type VizSyncSnapshot, type VizSyncStore } from "./viz-sync";
  import type { VizScaleMode } from "./viz-core";

  export interface Props {
    /** Optional externally owned sync store for programmatic control or persistence. */
    store?: VizSyncStore;
    /** Accessible group label describing the synchronized dashboard or panel set. */
    label?: string;
    /** Whether to display a compact active-filter / zoom / pin status bar when sync state is active. */
    showBar?: boolean;
    /** Initial analytical scale mode shared by descendant charts (`"linear"`, `"log"`, or `"normalized"`). */
    initialScaleMode?: VizScaleMode;
    /** Called whenever any linked synchronization state changes. */
    onsnapshotchange?: (snapshot: VizSyncSnapshot) => void;
    /** Previous callback, used only when onsnapshotchange is absent. @deprecated Use `onsnapshotchange` instead. */
    onchange?: (snapshot: VizSyncSnapshot) => void;
    /** Additional classes merged onto the group root. */
    class?: string;
    /** Synchronized child charts, frames, or dashboard panels. */
    children?: Snippet<[VizSyncSnapshot, VizSyncStore]>;
  }

  const {
    store: externalStore,
    label = "Synchronized visualizations",
    showBar = true,
    initialScaleMode = "linear",
    onsnapshotchange,
    onchange,
    class: className = "",
    children,
  }: Props = $props();

  // Intentionally initialize once per mounted group; external store or default store is owned for component lifetime.
  // svelte-ignore state_referenced_locally
  const syncStore = provideVizSync(externalStore ?? createVizSyncStore({ scaleMode: initialScaleMode }));
  let snapshot = $state<VizSyncSnapshot>(syncStore.getSnapshot());

  $effect(() => {
    return syncStore.subscribe((next) => {
      snapshot = next;
      (onsnapshotchange ?? onchange)?.(next);
    });
  });

  const hasActiveState = $derived(
    snapshot.brushRange !== null ||
      snapshot.selectedCategory !== null ||
      snapshot.pinnedPoint !== null ||
      snapshot.scaleMode !== "linear",
  );
</script>

<div
  data-viz-sync-group
  data-viz-sync-active={hasActiveState ? "" : undefined}
  role="group"
  aria-label={label}
  class={`flex flex-col gap-[var(--reddb-spatial-gap-md)] min-w-0 w-full ${className}`}
>
  {#if showBar && hasActiveState}
    <div
      data-viz-sync-bar
      role="status"
      class="flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-muted bg-elevation-sunken-surface px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted"
    >
      <div class="flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
        {#if snapshot.brushRange}
          <span class="inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 font-code numeric text-foreground border border-muted">
            Zoomed window
            <button
              type="button"
              class={quietControl({ ink: "muted", class: `${chartActionTarget} rounded-sm px-1` })}
              aria-label="Clear zoom"
              onclick={() => syncStore.setBrushRange(null)}
            >
              ×
            </button>
          </span>
        {/if}
        {#if snapshot.selectedCategory}
          <span class="inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 text-foreground border border-muted">
            Filter: <strong class="font-medium">{snapshot.selectedCategory}</strong>
            <button
              type="button"
              class={quietControl({ ink: "muted", class: `${chartActionTarget} rounded-sm px-1` })}
              aria-label="Clear category filter"
              onclick={() => syncStore.toggleCategory(null)}
            >
              ×
            </button>
          </span>
        {/if}
        {#if snapshot.pinnedPoint}
          <span class="inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 font-code numeric text-foreground border border-muted">
            Pin A: {snapshot.pinnedPoint.label}
            <button
              type="button"
              class={quietControl({ ink: "muted", class: `${chartActionTarget} rounded-sm px-1` })}
              aria-label="Unpin comparison anchor"
              onclick={() => syncStore.setPinnedPoint(null)}
            >
              ×
            </button>
          </span>
        {/if}
        {#if snapshot.scaleMode !== "linear"}
          <span class="inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] py-0.5 font-code text-foreground border border-muted">
            Scale: {snapshot.scaleMode}
          </span>
        {/if}
      </div>
      <button
        type="button"
        class={quietControl({ ink: "foreground", class: `${chartActionTarget} rounded-sm px-[var(--reddb-spatial-inset-sm)] py-0.5 text-caption font-medium` })}
        onclick={() => syncStore.resetAll()}
      >
        Reset all
      </button>
    </div>
  {/if}

  {@render children?.(snapshot, syncStore)}
</div>
