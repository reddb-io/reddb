<!--
  Responsive 12-column Bento grid for high-density real-time dashboards and
  fullscreen TV/NOC wallboards (3-way Svelte × React × GPUI parity).
-->
<script lang="ts">
  import { dashboardContainer, dashboardTracks } from "./dashboard-grid";
  import type { Snippet } from "svelte";
  import { chartPresetStyleVars, type ChartColorPreset } from "./core/chart-color";

  export interface Props {
    /** Desktop column track count (`4`, `6`, or `12`). Defaults to `12`. */
    columns?: 4 | 6 | 12;
    /** Enables ultra-dense wallboard spacing (`gap-sm` and zero nested chart chrome inset). */
    dense?: boolean;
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
    fullscreen = false,
    palette = "series",
    label = "Dashboard",
    class: className = "",
    children,
  }: Props = $props();

  const presetStyle = $derived(chartPresetStyleVars(palette));
</script>

<div class={dashboardContainer(fullscreen)}>
  <div
    data-dashboard-grid
    data-dense={dense ? "" : undefined}
    data-fullscreen={fullscreen ? "" : undefined}
    data-palette={palette}
    style={presetStyle}
    role="region"
    aria-label={label}
    class={`grid w-full min-w-0 ${dashboardTracks[columns]} ${
      dense
        ? "gap-[var(--reddb-spatial-gap-sm)] [--reddb-composition-inset:0px]"
        : "gap-[var(--reddb-spatial-gap-md)]"
    } ${className}`}
  >
    {@render children?.()}
  </div>
</div>
