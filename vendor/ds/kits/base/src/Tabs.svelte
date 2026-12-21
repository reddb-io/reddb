<!-- Accessible tab selection and keyboard navigation over caller-owned panel content. -->
<script lang="ts">
  import { enabledChoiceValue } from "./core/choices";
  import { tabsIndicator } from "./core/tabs-indicator";
  import { tabsPanelMotion } from "./core/tabs-panel-motion";
  import { blinkOnSelect } from "./core/flourish";
  import type { TabsContract } from "./core/contracts/tabs";
  import { tick, type Snippet } from "svelte";
  import { Tabs as Bits } from "bits-ui";
  import Button from "./Button.svelte";
  import { tabs, tabsButtonSize, type TabItem } from "./tabs.variants";
  import { getQuietDefaults } from "./quiet-defaults";
  import { isQuiet, tabsAccent, tabsDefaultVariant } from "./core/quiet-defaults";

  interface Props extends TabsContract {
    /** Called with the newly selected value. */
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
    variant: ownVariant,
    listOnly = false,
    fill = false,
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
  const quietRegion = getQuietDefaults();
  const variant = $derived(ownVariant ?? tabsDefaultVariant(isQuiet(quietRegion)));

  const accent = $derived(tabsAccent(isQuiet(quietRegion), variant));
  const styles = $derived(tabs({ size, overflow, fill, variant, orientation, accent }));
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

  // The active edge slides between tabs on the motion level's settle spring,
  // and the panel follows it in from that side.
  $effect(() => {
    const host = root;
    const list = host && [...host.querySelectorAll<HTMLElement>('[role="tablist"]')].find((candidate) => candidate.closest("[data-tabs]") === host);
    if (!host || !list) return;
    const stopEdge = tabsIndicator(list);
    const stopPanel = tabsPanelMotion(list, (tab) =>
      [...host.querySelectorAll<HTMLElement>("[data-tabs-owner]")].find(
        (panel) => panel.dataset.tabsOwner === ownerId && panel.dataset.tabValue === tab.dataset.value,
      ),
    );
    // A tab the user picks blinks once at expressive and playful.
    const stopBlink = blinkOnSelect(list, '[role="tab"][aria-selected="true"]');
    return () => {
      stopEdge();
      stopPanel();
      stopBlink();
    };
  });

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
    {#each items as item, index (item.value)}
      {#if item.group && item.group !== items[index - 1]?.group}
        <div class={styles.group()} aria-hidden="true" data-tabs-group>{item.group}</div>
      {/if}
      <Bits.Trigger value={tabKey(item.value)} disabled={item.disabled}>
        {#snippet child({ props })}
          <Button {...props} data-value={item.value} variant="ghost" size={tabsButtonSize(size)} class={styles.trigger({ class: triggerClass })}>{item.label}</Button>
        {/snippet}
      </Bits.Trigger>
    {/each}
  </Bits.List>
{/snippet}

<div
  bind:this={root}
  data-tabs
  data-size={size}
  data-variant={variant}
  data-fill={fill || undefined}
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
      <div data-tabs-header class={styles.header({ class: headerClass })}>{@render leading?.()}{@render tabList()}{@render actions?.()}</div>
    {:else}
      {@render tabList()}
    {/if}

    {#each listOnly ? [] : items as item (item.value)}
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
