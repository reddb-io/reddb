<!--
  A region that sets its own Theme or Density and tells the components inside
  it. At Tiny in the Application Theme, a control with no emphasis set draws
  its quiet form. A raw `data-density` attribute styles the region but cannot
  switch those defaults: components cannot read the DOM while rendering.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { checkStyles } from "./core/development";
  import type { RegionDensity, RegionTheme } from "./core/quiet-defaults";
  import { setQuietDefaults } from "./quiet-defaults";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "children"> {
    /** The region's Theme, written as `data-theme`. Unset inherits the parent's. */
    theme?: RegionTheme;
    /** The region's Density stop, written as `data-density`. Unset inherits the parent's. */
    density?: RegionDensity;
    /** The region element for rare imperative access. */
    ref?: HTMLDivElement;
    /** The region's content. */
    children?: Snippet;
  }

  let { theme, density, ref = $bindable(), children, ...rest }: Props = $props();

  setQuietDefaults(() => ({ theme, density }));

  $effect(() => {
    theme;
    checkStyles("AppearanceRegion", ref);
  });
</script>

<div {...rest} bind:this={ref} data-theme={theme} data-density={density}>
  {@render children?.()}
</div>
