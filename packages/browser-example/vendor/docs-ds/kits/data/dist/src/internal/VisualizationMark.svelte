<script lang="ts">
  import type { Snippet } from "svelte";
  import { getVisualizationHover } from "./visualization-hover";

  let { id, label, selected, onselect, children }: {
    id: string;
    label: string;
    selected?: string;
    onselect?: (id: string) => void;
    children: Snippet;
  } = $props();

  const hover = getVisualizationHover();
  const activeHover = $derived(hover?.hoveredId() ?? null);
  const dimmed = $derived(activeHover !== null && activeHover !== id);
</script>
<!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard access to the scroll region or conditionally interactive mark.) -->
<g data-mark-id={id} data-selected={selected === id ? "" : undefined} data-hovered={activeHover === id ? "" : undefined}
  role={onselect ? "button" : "group"} tabindex={onselect ? 0 : undefined}
  aria-pressed={onselect ? selected === id : undefined}
  onclick={onselect ? () => onselect?.(id) : undefined}
  onkeydown={onselect ? (event) => { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); onselect?.(id); } } : undefined}
  onpointerenter={(event) => hover?.enter(id, label, event)}
  onpointermove={(event) => hover?.move(event)}
  onpointerleave={() => hover?.leave(id)}
  class="outline-offset-2 transition-opacity duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] focus-visible:outline-2 focus-visible:outline-focus"
  style:opacity={dimmed ? 0.36 : 1}
  style:cursor={onselect ? "pointer" : undefined}>
  <title>{label}</title>
  {@render children()}
</g>
