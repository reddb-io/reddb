<script lang="ts">
  import { type Snippet } from "svelte";
  import type { InspectorPanelContract } from "../core/contracts/inspectorpanel";
  import { ScrollArea } from "@reddb-io/design-system/base";
  import { scrollShadow } from "@reddb-io/design-system/base/recipes";
  import { inspectorPanel } from "./settings.variants";
  interface Props extends InspectorPanelContract {
    /** Identity of the inspected item. */
    heading?: Snippet;
    /** Previous, next and close controls. */
    actions?: Snippet;
    /** View selector below the heading. */
    views?: Snippet;
    /** Details for the current view. */
    children?: Snippet;
    /** Additional root classes. */
    class?: string;
  }
  let { label, scrollLabel, size = "md", heading, views, actions, children, class: extra }: Props = $props();
  const s = $derived(inspectorPanel({ size }));
</script>

<ScrollArea label={scrollLabel} variant="plain" class={s.scroll({ class: extra })} {@attach scrollShadow}>
  <section aria-label={label} data-inspector-panel class={s.root()}>
    <div class={s.header()}>
      <div class={s.identity()}>{@render heading?.()}</div>
      {#if actions}<div class={s.actions()}>{@render actions()}</div>{/if}
      {#if views}<div class={s.views()}>{@render views()}</div>{/if}
    </div>
    <div class={s.body()}>{@render children?.()}</div>
  </section>
</ScrollArea>
