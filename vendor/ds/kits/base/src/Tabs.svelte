<!-- Accessible tab selection and keyboard navigation over caller-owned panel content. -->
<script lang="ts">
  import { enabledChoiceValue } from "./core/choices";
  import type { TabsContract } from "./core/contracts/tabs";
  import { tick, type Snippet } from "svelte";
  import { Tabs as Bits } from "bits-ui";
  import Button from "./Button.svelte";
  import { tabs, type TabItem } from "./tabs.variants";

  interface Props extends TabsContract {
    /** Called with the newly selected value (ADR 0026's value dialect). */
    onvaluechange?: (value: string) => void;
    /**
     * Panel content, rendered once per item inside that tab's panel; receives `{ value }`, the
     * tab's value, to choose what to show.
     */
    children?: Snippet<[{ value: string }]>;
    /** Optional content placed before the tablist, outside its keyboard navigation. */
    leading?: Snippet;
    /** Optional actions placed beside the tablist. */
    actions?: Snippet;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    label,
    items,
    value = $bindable(),
    orientation = "horizontal",
    disabled = false,
    followHash = false,
    size = "sm",
    onvaluechange,
    children,
    actions,
    leading,
    class: className,
    overflow = "wrap",
    innerClass,
    headerClass,
    listClass,
    triggerClass,
    contentClass,
  }: Props = $props();

  const styles = $derived(tabs({ size, overflow }));
  const ownerId = $props.id();
  let root = $state<HTMLElement>();
  const selected = $derived(enabledChoiceValue(items, value));
  // Bits reserves "" for an unselected root. Keep its internal keys separate
  // from the caller's values, including the empty string.
  const prefix = "tab:";
  const tabKey = (value: string) => prefix + value;

  function select(next: string): void {
    if (disabled || next === selected) return;
    value = next;
    onvaluechange?.(next);
  }

  async function selectFragment(): Promise<void> {
    if (disabled || !root || !location.hash) return;
    let targetId: string;
    try { targetId = decodeURIComponent(location.hash.slice(1)); } catch { return; }
    const target = document.getElementById(targetId);
    if (!target || !root.contains(target)) return;
    const panel = [...root.querySelectorAll<HTMLElement>("[data-tabs-owner]")]
      .filter((candidate) => candidate.dataset.tabsOwner === ownerId)
      .find((candidate) => candidate.contains(target));
    const next = panel?.dataset.tabValue;
    if (next === undefined || !items.some((item) => item.value === next && !item.disabled)) return;
    select(next);
    await tick();
    await new Promise<void>((resolve) => setTimeout(resolve));
    const visibleTarget = document.getElementById(targetId);
    visibleTarget?.focus({ preventScroll: true });
    if (typeof visibleTarget?.scrollIntoView === "function") {
      visibleTarget.scrollIntoView({ block: "nearest" });
    }
  }

  $effect(() => {
    if (!followHash || !root || typeof window === "undefined") return;
    const handleHash = () => void selectFragment();
    handleHash();
    window.addEventListener("hashchange", handleHash);
    return () => window.removeEventListener("hashchange", handleHash);
  });
</script>

{#snippet tabList()}
  <Bits.List aria-label={label} data-overflow={overflow} class={styles.list({ class: `${actions || leading ? "min-w-0 flex-1 border-b-0" : ""} ${listClass ?? ""}` })}>
    {#each items as item (item.value)}
      <Bits.Trigger value={tabKey(item.value)} disabled={item.disabled}>
        {#snippet child({ props })}
          <Button {...props} data-value={item.value} variant="ghost" {size} class={styles.trigger({ class: triggerClass })}>{item.label}</Button>
        {/snippet}
      </Bits.Trigger>
    {/each}
  </Bits.List>
{/snippet}

<div
  bind:this={root}
  data-tabs
  aria-label={label}
  class={styles.root({ class: className })}
>
  <Bits.Root
    value={selected === undefined ? "" : tabKey(selected)}
    onValueChange={next => select(next.slice(prefix.length))}
    {orientation}
    activationMode="automatic"
    loop={true}
    {disabled}
    aria-label={label}
    class={styles.inner({ class: innerClass })}
  >
    {#if actions || leading}
      <div data-tabs-header class={styles.bar({ class: headerClass })}>{@render leading?.()}{@render tabList()}{@render actions?.()}</div>
    {:else}
      {@render tabList()}
    {/if}

    {#each items as item (item.value)}
      <Bits.Content
        value={tabKey(item.value)}
        data-value={item.value}
        class={styles.content({ class: contentClass })}
        tabindex={0}
        data-tabs-owner={ownerId}
        data-tab-value={item.value}
      >
        {@render children?.({ value: item.value })}
      </Bits.Content>
    {/each}
  </Bits.Root>
</div>
