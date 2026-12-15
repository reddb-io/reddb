<script lang="ts">
  import { type Snippet } from "svelte";
  import type { InspectorPanelContract } from "../core/contracts/inspectorpanel";
  import { ScrollArea } from "@reddb-io/design-system/base";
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
  let { label, scrollLabel, heading, views, actions, children, class: extra }: Props = $props();
  const s = inspectorPanel();
</script>

<ScrollArea label={scrollLabel} variant="plain" class={s.root({ class: extra })}>
  <section aria-label={label} data-inspector-panel class={s.section()}>
    <div class={s.header()}>
      <div class={s.identity()}>{@render heading?.()}</div>
      {#if actions}<div class={s.actions()}>{@render actions()}</div>{/if}
      {@render views?.()}
    </div>
    {@render children?.()}
  </section>
</ScrollArea>
