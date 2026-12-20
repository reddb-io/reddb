<script lang="ts">
  import type { ToolbarContract } from "../core/contracts/toolbar";
  import { Toolbar as Bits } from "bits-ui";
  import { getContext, setContext, tick, untrack } from "svelte";
  import { Button, Divider, DropdownMenu, Icon, Link, Tooltip, quietControl } from "@reddb-io/design-system/base";
  import {
    CONTROL_SIZE_CONTEXT,
    collapseTail,
    coreControlSize,
    observeRowCollapse,
    resolveControlSize,
    rowEntries,
    type ControlSize,
    type RowCollapseObserver,
  } from "@reddb-io/design-system/base/recipes";
  import { toolbarFocusAfterCollapse, toolbarIconOnly, toolbarMenuItems, toolbarOverflow, type ToolbarItem } from "./command-surfaces.behavior";
  import { toolbar } from "./toolbar.variants";

  interface Props extends ToolbarContract {
    /** Extra classes, merged over the root slot's own, onto the toolbar element. */
    class?: string;
  }

  let {
    label,
    items = [],
    orientation = "horizontal",
    size: ownSize,
    appearance = "outline",
    loop = true,
    overflow = "wrap",
    moreLabel = "More",
    class: className,
  }: Props = $props();

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const size = $derived(resolveControlSize(ownSize, groupSize));
  setContext(CONTROL_SIZE_CONTEXT, untrack(() => resolveControlSize(ownSize, groupSize)));
  const policy = $derived(toolbarOverflow(orientation, overflow));
  const slots = $derived(toolbar({ appearance, orientation, size: coreControlSize(size), overflow: policy }));
  let root = $state<HTMLElement>();
  let hidden = $state<readonly string[]>([]);
  let observer: RowCollapseObserver | undefined;
  const entries = $derived(rowEntries(items, policy === "collapse" ? hidden : []));

  // The adapter owns the element and its lifecycle; the measuring and the fit
  // live in the portable overflow core.
  $effect(() => {
    if (policy !== "collapse" || root === undefined) return;
    const element = root;
    const active = untrack(() =>
      observeRowCollapse(element, {
        ids: () => items.map((item) => item.id),
        plan: collapseTail,
        onchange(next) {
          const restore = toolbarFocusAfterCollapse(element, next);
          hidden = next;
          if (restore) void tick().then(restore);
        },
      }),
    );
    observer = active;
    return () => {
      active.disconnect();
      observer = undefined;
      hidden = [];
    };
  });

  // Measure again after every render of a new item list or hidden set.
  $effect(() => {
    void items;
    void hidden;
    untrack(() => observer?.update());
  });
</script>

{#snippet face(item: ToolbarItem)}
  {#if item.icon}<Icon icon={item.icon} size={toolbarIconOnly(item) ? "md" : "text"} aria-hidden="true" />{/if}
  {#if !toolbarIconOnly(item)}{item.label}{/if}
{/snippet}

{#snippet control(item: ToolbarItem, tip: Record<string, unknown>)}
  {@const iconOnly = toolbarIconOnly(item)}
  {#if item.href !== undefined && !item.disabled}
    <Bits.Link {...tip}>
      {#snippet child({ props: linkProps })}
        <Link
          {...linkProps}
          data-toolbar-item={item.id}
          data-overflow-item={policy === "collapse" ? item.id : undefined}
          href={item.href!}
          aria-label={iconOnly ? item.label : undefined}
          class={quietControl({ class: slots.item({ class: ["rounded-md no-underline", iconOnly && slots.icon()] }) })}
        >{@render face(item)}</Link>
      {/snippet}
    </Bits.Link>
  {:else}
    <Bits.Button {...tip} disabled={item.disabled}>
      {#snippet child({ props: buttonProps })}
        <Button
          {...buttonProps}
          data-toolbar-item={item.id}
          data-overflow-item={policy === "collapse" ? item.id : undefined}
          disabled={item.disabled}
          variant="ghost"
          {size}
          aria-label={iconOnly ? item.label : undefined}
          aria-pressed={item.pressed}
          aria-expanded={item.expanded}
          aria-controls={item.controls}
          class={slots.item({ class: iconOnly ? slots.icon() : undefined })}
          onclick={() => item.onselect?.()}
        >{@render face(item)}</Button>
      {/snippet}
    </Bits.Button>
  {/if}
{/snippet}

<Bits.Root {orientation} {loop}>
  {#snippet child({ props })}
    <div
      {...props}
      bind:this={root}
      data-command-toolbar
      data-overflow={policy}
      aria-label={label}
      aria-orientation={orientation}
      class={slots.root({ class: className })}
    >
      {#each entries as entry, index (entry.kind === "item" ? entry.item.id : "\u0000more")}
        {#if entry.kind === "more"}
          <span data-overflow-more class={slots.more()}>
            <DropdownMenu
              toolbarItem
              triggerLabel={moreLabel}
              contentLabel={`${label}: ${moreLabel}`}
              items={toolbarMenuItems(entry.items)}
              variant="ghost"
              size={coreControlSize(size)}
              align="end"
            />
          </span>
        {:else}
          {@const item = entry.item}
          {#if item.separatorBefore && index > 0}<Divider orientation={orientation === "horizontal" ? "vertical" : "horizontal"} class={orientation === "horizontal" ? slots.divider() : undefined} />{/if}
          {#if toolbarIconOnly(item)}
            <Tooltip content={item.label} disabled={item.disabled}>
              {#snippet child({ props: tip })}{@render control(item, tip)}{/snippet}
            </Tooltip>
          {:else}{@render control(item, {})}{/if}
        {/if}
      {/each}
    </div>
  {/snippet}
</Bits.Root>
