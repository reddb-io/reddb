<script lang="ts">
  import { type Snippet } from "svelte";
  import type { SettingsOverviewContract } from "../core/contracts/settingsoverview";
  import { Button, ScrollArea } from "@reddb-io/design-system/base";
  import { settingsOverview } from "./settings.variants";
  import { toggleSections } from "../core/settings";
  interface Props extends SettingsOverviewContract {
    /** Search, title or density controls beside the disclosure action. */
    toolbar?: Snippet;
    /** Settings sections in reading order. */
    children?: Snippet;
    /** Reports the requested closed keys after toggling the visible groups. */
    oncollapsedchange?: (keys: readonly string[]) => void;
    /** Additional root classes. */
    class?: string;
  }
  let { label, sections, collapsed = $bindable(), expandLabel = "Expand all", collapseLabel = "Collapse all",
    oncollapsedchange, toolbar, children, class: extra }: Props = $props();
  const s = settingsOverview();
  let local = $state<readonly string[]>([]);
  const active = $derived(collapsed ?? local);
  const allClosed = $derived(sections.every(id => active.includes(id)));
</script>

<div class={s.root({ class: extra })} data-settings-workspace>
  <div class={s.toolbar()}>
    {@render toolbar?.()}
    <Button variant="ghost" size="sm" class={s.toggle()} disabled={!sections.length}
      onclick={() => { local = toggleSections(active, sections); if (collapsed !== undefined) collapsed = local; oncollapsedchange?.(local); }}>
      {allClosed ? expandLabel : collapseLabel}
    </Button>
  </div>
  <ScrollArea data-settings-scroll {label} variant="plain" class={s.scroll()}>
    <div class={s.body()}>{@render children?.()}</div>
  </ScrollArea>
</div>
