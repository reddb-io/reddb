<script lang="ts">
  import { type Snippet } from "svelte";
  import type { SettingsSectionContract } from "../core/contracts/settingssection";
  import { Button, Icon } from "@reddb-io/design-system/base";
  import { settingsSection } from "./settings.variants";
  interface Props extends SettingsSectionContract {
    /** Decorative leading glyph. */
    icon?: Snippet;
    /** Content controlled by this section. */
    children?: Snippet;
    /** Local commands below the content. */
    actions?: Snippet;
    /** Requests the next disclosure state. */
    onopenchange?: (open: boolean) => void;
    /** Additional root classes. */
    class?: string;
  }
  let { title, count, open = $bindable(), onopenchange, icon, children, actions, class: extra }: Props = $props();
  const uid = $props.id();
  let local = $state(true);
  const active = $derived(open ?? local);
  const s = $derived(settingsSection({ open: active }));
</script>

<section aria-labelledby={uid} data-settings-group class={s.root({ class: extra })}>
  <h2 class={s.heading()}>
    <Button id={uid} variant="ghost" aria-expanded={active} aria-controls={uid + "-body"} class={s.trigger()}
      onclick={() => { local = !active; if (open !== undefined) open = local; onopenchange?.(local); }}>
      {@render icon?.()}{title}
      {#if count !== undefined}<span class={s.count()} aria-hidden="true">{count}</span>{/if}
      <Icon icon="chevron-down" size="text" color="ink-muted" class={s.arrow()} />
    </Button>
  </h2>
  <div id={uid + "-body"} hidden={!active}>
    {@render children?.()}
    {#if actions}<div role="group" aria-label={title + " actions"} class={s.actions()}>{@render actions()}</div>{/if}
  </div>
</section>
