<!--
  Responsive 12-column Bento grid for high-density real-time dashboards and
  fullscreen TV/NOC wallboards (3-way Svelte × React × GPUI parity). Tiles
  added, removed or reordered slide to their new places (`layoutFlip`).
-->
<script lang="ts">
  import { layoutFlip } from "@reddb-io/design-system/base/recipes";
  import { dashboardContainer, dashboardTracks } from "./dashboard-grid";
  import type { Snippet } from "svelte";
  import { chartPresetStyleVars, type ChartColorPreset } from "./core/chart-color";
  import { dashboardGrid, dashboardGridSize, type DashboardGridSize } from "./dashboard-grid.variants";

  export interface Props {
    /** Desktop column track count (`4`, `6`, or `12`). Defaults to `12`. */
    columns?: 4 | 6 | 12;
    /** Enables ultra-dense wallboard spacing (the `xs` gutter and zero nested chart chrome inset). */
    dense?: boolean;
    /**
     * The gutter between tiles, `xs` to `lg`, relative to Density. Defaults to `sm` (the md gap),
     * or `xs` when `dense`.
     */
    size?: DashboardGridSize;
    /** Promotes the grid to a full-viewport TV/wallboard container (`100vw × 100dvh`). */
    fullscreen?: boolean;
    /** Scoped chart palette preset (`"series"`, `"brand"`, `"theme"`, or `"monochrome"`). */
    palette?: ChartColorPreset;
    /** Accessible region label for screen readers. */
    label?: string;
    /** Extra classes merged onto the grid container. */
    class?: string;
    /** Dashboard tiles and frames placed inside the Bento grid. */
    children?: Snippet;
  }

  let {
    columns = 12,
    dense = false,
    size,
    fullscreen = false,
    palette = "series",
    label = "Dashboard",
    class: className = "",
    children,
  }: Props = $props();

  const presetStyle = $derived(chartPresetStyleVars(palette));
  const step = $derived(dashboardGridSize(size, dense));
</script>

<div class={dashboardContainer(fullscreen)}>
  <div
    data-dashboard-grid
    data-dense={dense ? "" : undefined}
    data-size={step}
    data-fullscreen={fullscreen ? "" : undefined}
    data-palette={palette}
    style={presetStyle}
    role="region"
    aria-label={label}
    class={dashboardGrid({ size: step, dense, class: [dashboardTracks[columns], className] })}
    {@attach layoutFlip}
  >
    {@render children?.()}
  </div>
</div>
