<script lang="ts">
  // A line-like mark (an edge, a link, a channel) is hit only on its painted
  // stroke, often 1–3px. This transparent twin of its path widens the pointer
  // target to the target floor (24px, 44px under a coarse pointer, ADR 0022) in
  // screen pixels, whatever the chart's scale. It is drawn first, under the mark.
  let { d }: { d: string } = $props();
</script>
<path {d} data-hit-stroke fill="none" stroke="transparent" pointer-events="stroke" stroke-linecap="round" vector-effect="non-scaling-stroke" style:stroke-width="var(--reddb-spatial-target-min)" />
