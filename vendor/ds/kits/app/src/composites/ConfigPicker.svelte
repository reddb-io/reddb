<!--
  ConfigPicker — compact trigger opening a searchable cascading flyout picker
  with optional lateral sub-option menus (e.g. Thinking effort / Provider -> Model)
  and an optional footer metrics flyout (e.g. View Usage with radial quota rings).
-->
<script lang="ts">
  import { tick, untrack } from "svelte";
  import { Badge, Input, RadialProgress, quietControl } from "@reddb-io/design-system/base";
  import {
    filterConfigPickerItems,
    resolveConfigPickerDetail,
    type ConfigPickerAccent,
    type ConfigPickerContract,
    type ConfigPickerItem,
    type ConfigPickerSubOption,
  } from "../core/contracts/configpicker";
  import { configPicker } from "./config-picker.variants";

  interface Props extends ConfigPickerContract {
    /** Called when a primary item (and optional sub-option) is selected. */
    onselect?: (itemId: string, subOptionId?: string) => void;
    /** Reports open/close transitions. */
    onopenchange?: (open: boolean) => void;
    /** Extra classes merged onto the root wrapper. */
    class?: string;
  }

  let {
    label,
    heading,
    items,
    value = $bindable(),
    subValue = $bindable(),
    placeholder = "Select…",
    searchable = true,
    searchPlaceholder = "Search…",
    emptyMessage = "No matching options",
    side = "bottom",
    open = $bindable(),
    defaultOpen = false,
    disabled = false,
    footerPanel,
    onselect,
    onopenchange,
    class: className,
  }: Props = $props();

  let localOpen = $state(untrack(() => defaultOpen));
  const isOpen = $derived(open ?? localOpen);
  let query = $state("");
  let hoveredKey = $state<string | null>(null);
  let activeIndex = $state(0);
  let activeSubIndex = $state(0);
  let focusZone = $state<"main" | "sub">("main");
  let flyoutSide = $state<"end" | "start">("end");
  let effectiveSide = $state<"top" | "bottom">(untrack(() => side));

  let triggerEl = $state<HTMLButtonElement>();
  let rootEl = $state<HTMLDivElement>();
  let panelEl = $state<HTMLDivElement>();
  let searchEl = $state<HTMLInputElement>();

  const filtered = $derived(filterConfigPickerItems(items, query));
  const selectedItem = $derived(items.find((item) => item.id === value));
  const triggerDetail = $derived(
    selectedItem ? resolveConfigPickerDetail(selectedItem, value, subValue) : undefined,
  );
  const styles = $derived(configPicker({ side: effectiveSide, flyoutSide }));

  const activeFlyoutEntry = $derived.by(() => {
    if (!isOpen || !hoveredKey) return null;
    if (footerPanel && hoveredKey === `__footer__:${footerPanel.id}`) {
      return { kind: "footer" as const, panel: footerPanel };
    }
    const found = filtered.find((entry) => entry.item.id === hoveredKey);
    if (!found) return null;
    const subOptions = found.matchedSubOptions ?? found.item.subOptions;
    if (!subOptions?.length) return null;
    return { kind: "sub" as const, item: found.item, subOptions };
  });

  function accentClass(accent?: ConfigPickerAccent): string {
    return configPicker({ accent: accent ?? "series-1" }).iconSlot();
  }

  function setOpen(next: boolean): void {
    if (next && disabled) return;
    open = next;
    localOpen = next;
    onopenchange?.(next);
    if (next) {
      query = "";
      focusZone = "main";
      const idx = Math.max(0, items.findIndex((i) => i.id === value));
      activeIndex = idx;
      const initialItem = items[idx];
      hoveredKey = initialItem?.subOptions?.length ? initialItem.id : null;
      effectiveSide = side;
      if (rootEl && typeof window !== "undefined") {
        const triggerRect = rootEl.getBoundingClientRect();
        if (side === "bottom" && triggerRect.bottom + 320 > window.innerHeight && triggerRect.top > 320) {
          effectiveSide = "top";
        } else if (side === "top" && triggerRect.top < 320 && window.innerHeight - triggerRect.bottom > 320) {
          effectiveSide = "bottom";
        }
      }
      void tick().then(() => {
        if (panelEl && typeof window !== "undefined") {
          const rect = panelEl.getBoundingClientRect();
          flyoutSide = rect.right + 300 > window.innerWidth ? "start" : "end";
        }
        if (isOpen) (searchable ? searchEl : panelEl)?.focus();
      });
    } else {
      hoveredKey = null;
      focusZone = "main";
    }
  }

  function commitSelection(item: ConfigPickerItem, subOption?: ConfigPickerSubOption): void {
    if (item.disabled || subOption?.disabled) return;
    const nextSub = subOption?.id ?? (item.id === value ? subValue : item.subValue) ?? item.subOptions?.[0]?.id;
    value = item.id;
    if (nextSub !== undefined) subValue = nextSub;
    onselect?.(item.id, nextSub);
    setOpen(false);
    triggerEl?.focus();
  }

  $effect(() => {
    if (!isOpen || typeof window === "undefined") return;
    const onPointerDown = (event: MouseEvent) => {
      const target = event.target as Node | null;
      if (rootEl && target && rootEl.contains(target)) return;
      setOpen(false);
    };
    window.addEventListener("mousedown", onPointerDown);
    return () => {
      window.removeEventListener("mousedown", onPointerDown);
    };
  });

  function handlePanelKeydown(event: KeyboardEvent): void {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false);
      triggerEl?.focus();
    } else if (event.key === "ArrowDown") {
      event.preventDefault();
      if (focusZone === "sub" && activeFlyoutEntry?.kind === "sub") {
        activeSubIndex = (activeSubIndex + 1) % activeFlyoutEntry.subOptions.length;
      } else if (filtered.length > 0) {
        activeIndex = (activeIndex + 1) % filtered.length;
        const entry = filtered[activeIndex];
        hoveredKey = entry?.item.subOptions?.length ? entry.item.id : null;
      }
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      if (focusZone === "sub" && activeFlyoutEntry?.kind === "sub") {
        activeSubIndex =
          (activeSubIndex - 1 + activeFlyoutEntry.subOptions.length) %
          activeFlyoutEntry.subOptions.length;
      } else if (filtered.length > 0) {
        activeIndex = (activeIndex - 1 + filtered.length) % filtered.length;
        const entry = filtered[activeIndex];
        hoveredKey = entry?.item.subOptions?.length ? entry.item.id : null;
      }
    } else if (event.key === "ArrowRight") {
      const entry = filtered[activeIndex];
      if (entry?.item.subOptions?.length) {
        event.preventDefault();
        hoveredKey = entry.item.id;
        focusZone = "sub";
        const subs = entry.matchedSubOptions ?? entry.item.subOptions;
        const currentSubId = entry.item.id === value ? (subValue ?? entry.item.subValue) : entry.item.subValue;
        activeSubIndex = Math.max(0, subs.findIndex((s) => s.id === currentSubId));
      }
    } else if (event.key === "ArrowLeft" && focusZone === "sub") {
      event.preventDefault();
      focusZone = "main";
    } else if (event.key === "Enter") {
      if (focusZone === "sub" && activeFlyoutEntry?.kind === "sub") {
        const sub = activeFlyoutEntry.subOptions[activeSubIndex];
        if (sub) {
          event.preventDefault();
          commitSelection(activeFlyoutEntry.item, sub);
        }
      } else {
        const entry = filtered[activeIndex];
        if (entry) {
          event.preventDefault();
          const subs = entry.matchedSubOptions ?? entry.item.subOptions;
          if (entry.matchedSubOptions?.length === 1) {
            commitSelection(entry.item, entry.matchedSubOptions[0]);
          } else if (subs?.length && focusZone === "main" && query.trim() === "") {
            commitSelection(entry.item);
          } else {
            commitSelection(entry.item);
          }
        }
      }
    }
  }
</script>

<div
  bind:this={rootEl}
  data-config-picker
  data-open={isOpen ? "true" : "false"}
  class={styles.root({ class: className })}
>
  <button
    type="button"
    bind:this={triggerEl}
    data-config-picker-trigger
    aria-label={[label, selectedItem?.iconText, selectedItem?.label ?? placeholder, triggerDetail].filter(Boolean).join(" ")}
    aria-haspopup="dialog"
    aria-expanded={isOpen}
    {disabled}
    onclick={() => setOpen(!isOpen)}
    class={quietControl({
      ink: "foreground",
      selected: isOpen,
      class: styles.trigger(),
    })}
  >
    {#if selectedItem?.iconText}
      <span aria-hidden="true" class={accentClass(selectedItem.accent)}>{selectedItem.iconText}</span>
    {/if}
    <span class={styles.triggerLabel()}>{selectedItem ? selectedItem.label : placeholder}</span>
    {#if triggerDetail}
      <span class={styles.triggerDetail()}>{triggerDetail}</span>
    {/if}
    <svg
      aria-hidden="true"
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      stroke-width="1.6"
      stroke-linecap="round"
      stroke-linejoin="round"
      class={`${styles.triggerChevron()} ${isOpen ? "rotate-180" : ""}`}
    >
      <path d="M3 4.5L6 7.5L9 4.5" />
    </svg>
  </button>

  {#if isOpen}
    <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
    <div
      bind:this={panelEl}
      role="dialog"
      tabindex="-1"
      aria-label={label}
      data-config-picker-popover
      onkeydown={handlePanelKeydown}
      class={styles.panel()}
    >
      {#if heading}
        <div class={styles.headingRow()}>
          <span class={styles.heading()}>{heading}</span>
        </div>
      {/if}

      {#if searchable}
        <div class={styles.searchWrap()}>
          <Input
            bind:ref={searchEl}
            type="search"
            size="sm"
            data-config-picker-search
            aria-label={`Search ${label}`}
            placeholder={searchPlaceholder}
            value={query}
            onvaluechange={(next) => {
              query = String(next ?? "");
              activeIndex = 0;
              focusZone = "main";
              const first = filterConfigPickerItems(items, query)[0];
              hoveredKey = first?.matchedSubOptions?.length || first?.item.subOptions?.length ? first.item.id : null;
            }}
          />
        </div>
      {/if}

      <div role="menu" aria-label={label} class={styles.list()}>
        {#each filtered as entry, idx (entry.item.id)}
          {@const item = entry.item}
          {@const prevGroup = idx > 0 ? filtered[idx - 1]?.item.group : undefined}
          {@const selected = item.id === value}
          {@const highlighted = idx === activeIndex && focusZone === "main"}
          {@const detail = resolveConfigPickerDetail(item, value, subValue)}
          {@const hasSub = Boolean((entry.matchedSubOptions ?? item.subOptions)?.length)}
          {#if item.group && item.group !== prevGroup}
            <div class={styles.groupHeading()}>{item.group}</div>
          {/if}
          <button
            type="button"
            role="menuitem"
            data-config-picker-item={item.id}
            aria-current={selected ? "true" : undefined}
            disabled={item.disabled}
            onmouseenter={() => {
              activeIndex = idx;
              focusZone = "main";
              hoveredKey = hasSub ? item.id : null;
            }}
            onfocus={() => {
              activeIndex = idx;
              hoveredKey = hasSub ? item.id : null;
            }}
            onclick={() => commitSelection(item, entry.matchedSubOptions?.[0])}
            class={quietControl({
              ink: "foreground",
              selected: highlighted || hoveredKey === item.id,
              class: styles.itemRow(),
            })}
          >
            <span class={styles.itemLeading()}>
              {#if item.iconText}
                <span aria-hidden="true" class={accentClass(item.accent)}>{item.iconText}</span>
              {/if}
              <span class={`${styles.itemLabel()} ${selected ? "font-medium" : "font-normal"}`}>
                {item.label}
              </span>
              {#if detail}
                <span class={styles.itemDetail()}>{detail}</span>
              {/if}
              {#if item.badge}
                <Badge variant="tinted" tone="neutral">{item.badge}</Badge>
              {/if}
              {#if item.info}
                <span title={item.info} aria-label={item.info} class={styles.itemInfo()}>i</span>
              {/if}
            </span>
            <span class={styles.itemTrailing()}>
              {#if selected}
                <span aria-hidden="true" class="text-foreground">✓</span>
              {:else if hasSub}
                <span aria-hidden="true">›</span>
              {/if}
            </span>
          </button>
        {:else}
          <div data-config-picker-empty class={styles.empty()}>{emptyMessage}</div>
        {/each}
      </div>

      {#if footerPanel}
        {@const footerKey = `__footer__:${footerPanel.id}`}
        <div class={styles.footer()}>
          <button
            type="button"
            role="menuitem"
            data-config-picker-footer={footerPanel.id}
            onmouseenter={() => (hoveredKey = footerKey)}
            onfocus={() => (hoveredKey = footerKey)}
            onclick={() => (hoveredKey = hoveredKey === footerKey ? null : footerKey)}
            class={quietControl({
              ink: "foreground",
              selected: hoveredKey === footerKey,
              class: styles.itemRow(),
            })}
          >
            <span class={styles.itemLeading()}>
              <svg
                aria-hidden="true"
                viewBox="0 0 16 16"
                fill="none"
                stroke="currentColor"
                stroke-width="1.5"
                stroke-linecap="round"
                stroke-linejoin="round"
                class="size-4 shrink-0 text-ink-muted"
              >
                <path d="M2.5 11.5a6.5 6.5 0 1 1 11 0" />
                <path d="M8 9l2.5-3" />
              </svg>
              <span class={styles.itemLabel()}>{footerPanel.label}</span>
            </span>
            <span aria-hidden="true" class={styles.itemTrailing()}>›</span>
          </button>
        </div>
      {/if}

      <!-- Lateral Cascading Sub-Options Flyout -->
      {#if activeFlyoutEntry?.kind === "sub"}
        {@const parentItem = activeFlyoutEntry.item}
        {@const subList = activeFlyoutEntry.subOptions}
        {@const activeSubId = parentItem.id === value ? (subValue ?? parentItem.subValue) : parentItem.subValue}
        <div
          role="menu"
          aria-label={parentItem.subHeading ?? `${parentItem.label} options`}
          data-config-picker-flyout={parentItem.id}
          class={styles.flyout()}
        >
          {#if parentItem.subHeading}
            <div class={styles.headingRow()}>
              <span class={styles.heading()}>{parentItem.subHeading}</span>
              {#if parentItem.subInfo}
                <span title={parentItem.subInfo} aria-label={parentItem.subInfo} class={styles.itemInfo()}>i</span>
              {/if}
            </div>
          {/if}
          {#each subList as sub, sIdx (sub.id)}
            {@const subSelected = parentItem.id === value && activeSubId === sub.id}
            {@const subHighlighted = focusZone === "sub" && sIdx === activeSubIndex}
            <button
              type="button"
              role="menuitem"
              data-config-picker-suboption={`${parentItem.id}:${sub.id}`}
              aria-current={subSelected ? "true" : undefined}
              disabled={sub.disabled}
              onmouseenter={() => {
                focusZone = "sub";
                activeSubIndex = sIdx;
              }}
              onclick={() => commitSelection(parentItem, sub)}
              class={quietControl({
                ink: "foreground",
                selected: subSelected || subHighlighted,
                class: styles.subItemRow(),
              })}
            >
              <span class={styles.subItemMeta()}>
                <span class="flex items-center gap-[var(--reddb-spatial-gap-sm)]">
                  <span class={subSelected ? "font-medium text-foreground" : "text-foreground"}>{sub.label}</span>
                  {#if sub.badge}
                    <Badge variant="tinted" tone="neutral">{sub.badge}</Badge>
                  {/if}
                </span>
                {#if sub.description}
                  <span class={styles.subItemDesc()}>{sub.description}</span>
                {/if}
              </span>
              {#if subSelected}
                <span aria-hidden="true" class="shrink-0 text-foreground">✓</span>
              {/if}
            </button>
          {/each}
        </div>
      {:else if activeFlyoutEntry?.kind === "footer"}
        {@const fp = activeFlyoutEntry.panel}
        <div
          role="region"
          aria-label={fp.heading ?? fp.label}
          data-config-picker-metrics={fp.id}
          class={styles.metricsFlyout()}
        >
          {#if fp.heading}
            <span class={styles.heading()}>{fp.heading}</span>
          {/if}
          {#each fp.groups as group (group.heading)}
            <div class={styles.metricGroup()}>
              <span class={styles.metricGroupTitle()}>{group.heading}</span>
              {#each group.metrics as metric (metric.id)}
                <div class={styles.metricRow()}>
                  <div class={styles.metricMeta()}>
                    <span class={styles.metricLabel()}>{metric.label}</span>
                    {#if metric.subtitle}
                      <span class={styles.metricSub()}>{metric.subtitle}</span>
                    {/if}
                  </div>
                  <div class={styles.metricValueWrap()}>
                    <span class={styles.metricValue()}>{metric.valueText}</span>
                    <RadialProgress
                      value={metric.percent}
                      label={`${metric.label}: ${metric.valueText}`}
                      tone={metric.tone ?? "success"}
                      diameter={18}
                    >
                      {#snippet center()}<span></span>{/snippet}
                    </RadialProgress>
                  </div>
                </div>
              {/each}
            </div>
          {/each}
        </div>
      {/if}
    </div>
  {/if}
</div>
