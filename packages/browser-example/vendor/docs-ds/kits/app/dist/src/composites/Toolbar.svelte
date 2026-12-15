<script lang="ts">
  import type { ToolbarContract } from "../core/contracts/toolbar";
  import { Toolbar as Bits } from "bits-ui";
  import { getContext, setContext, tick, untrack } from "svelte";
  import { Button, DropdownMenu, Link, quietControl } from "@reddb-io/design-system/base";
  import {
    CONTROL_SIZE_CONTEXT,
    collapseTail,
    observeRowCollapse,
    resolveControlSize,
    rowEntries,
    type ControlSize,
    type RowCollapseObserver,
  } from "@reddb-io/design-system/base/recipes";
  import { toolbarFocusAfterCollapse, toolbarMenuItems, toolbarOverflow } from "./command-surfaces.behavior";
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
    loop = true,
    overflow = "wrap",
    moreLabel = "More",
    class: className,
  }: Props = $props();

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const size = $derived(resolveControlSize(ownSize, groupSize));
  setContext(CONTROL_SIZE_CONTEXT, untrack(() => resolveControlSize(ownSize, groupSize)));
  const policy = $derived(toolbarOverflow(orientation, overflow));
  const slots = $derived(toolbar({ orientation, size, overflow: policy }));
  let root = $state<HTMLElement>();
  let hidden = $state<readonly string[]>([]);
  let observer: RowCollapseObserver | undefined;
  const entries = $derived(rowEntries(items, policy === "collapse" ? hidden : []));

  // The adapter owns the element and its lifecycle; the measuring and the fit
  // live in the portable overflow core (ADR 0053).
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
      {#each entries as entry (entry.kind === "item" ? entry.item.id : "\u0000more")}
        {#if entry.kind === "more"}
          <span data-overflow-more class={slots.more()}>
            <DropdownMenu
              toolbarItem
              triggerLabel={moreLabel}
              contentLabel={`${label}: ${moreLabel}`}
              items={toolbarMenuItems(entry.items)}
              variant="ghost"
              {size}
              align="end"
            />
          </span>
        {:else}
          {@const item = entry.item}
          {@const href = item.href}
          {#if href !== undefined && !item.disabled}
            <Bits.Link>
              {#snippet child({ props: linkProps })}
                <Link
                  {...linkProps}
                  data-toolbar-item
                  data-overflow-item={policy === "collapse" ? item.id : undefined}
                  {href}
                  class={quietControl({ class: slots.item({ class: "rounded-md no-underline" }) })}
                >{item.label}</Link>
              {/snippet}
            </Bits.Link>
          {:else}
            <Bits.Button disabled={item.disabled}>
              {#snippet child({ props: buttonProps })}
                <Button
                  {...buttonProps}
                  data-toolbar-item
                  data-overflow-item={policy === "collapse" ? item.id : undefined}
                  disabled={item.disabled}
                  variant="ghost"
                  {size}
                  class={slots.item()}
                  onclick={() => item.onselect?.()}
                >{item.label}</Button>
              {/snippet}
            </Bits.Button>
          {/if}
        {/if}
      {/each}
    </div>
  {/snippet}
</Bits.Root>
