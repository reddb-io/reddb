<!--
  StatusBar — a Primitive: it imports no other Kit component but Base's
  NumberTicker, the inline number a reading leads with.

  The strip along the bottom of an application window. Each reading is a short
  label at the bar's start or end; a feedback tone adds a mark before it, and
  the words still carry the meaning. A reading with a `value` leads with that
  number — a query's rows, its time — counting toward each new one. A reading that can be pressed (switch the
  branch, open the connection) is a real <button>; the rest are plain text, so
  the bar never wears pressable styling it cannot honour. A reading that is on
  (a pressed filter) is `selected` and wears the selection language.

  `controlStart` and `controlEnd` hold the bar's own controls — an xs
  ToggleGroup filter, a Clear or collapse IconButton — at the bar's outer
  edges. They are snippets, so the bar stays a Primitive; it hands its
  controls a size one step below its own height through the control-size
  context, and a control that names its own size keeps it.
-->
<script lang="ts">
  import type { StatusBarContract, StatusBarItem } from "../core/contracts/statusbar";
  import { setContext, untrack, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { NumberTicker, quietControl } from "@reddb-io/design-system/base";
  import { CONTROL_SIZE_CONTEXT } from "@reddb-io/design-system/base/recipes";
  import { STATUS_BAR_CONTROL_SIZE, statusBar } from "./status-bar.variants";

  interface Props extends StatusBarContract, Omit<HTMLAttributes<HTMLDivElement>, keyof StatusBarContract | "class" | "children" | "onselect"> {
    /** Called with an interactive item's id when it is pressed. */
    onselect?: (id: string) => void;
    /** A control at the bar's start edge, before the start readings: an xs ToggleGroup, an IconButton. */
    controlStart?: Snippet;
    /** A control at the bar's end edge, after the end readings: Clear, expand or collapse. */
    controlEnd?: Snippet;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  // A caller's children have no place in the bar; keep them off the root element.
  const { label = "Status", items, size, onselect, controlStart, controlEnd, class: className, children: _children, ...rest }: Props & { children?: unknown } = $props();

  const resolvedSize = $derived(size ?? "sm");
  const slots = $derived(statusBar({ size: resolvedSize }));
  const start = $derived(items.filter((item) => item.side !== "end"));
  const end = $derived(items.filter((item) => item.side === "end"));
  // The controls in the slots take a step below the bar's height unless they name their own.
  setContext(CONTROL_SIZE_CONTEXT, untrack(() => STATUS_BAR_CONTROL_SIZE[size ?? "sm"]));
</script>

<!-- One line, so no whitespace text node sits between the mark, value, label and description.
     The space after a value is read ("1,204 rows"), not drawn: a flex row drops it. -->
{#snippet reading(item: StatusBarItem)}{#if item.tone}<span class={statusBar({ tone: item.tone }).mark()} aria-hidden="true"></span>{/if}{#if item.value !== undefined}<NumberTicker value={item.value} format={item.format} class="shrink-0" />{" "}{/if}{#if item.label}<span class={slots.text()}>{item.label}</span>{/if}{#if item.description}<span class="sr-only">, {item.description}</span>{/if}{/snippet}

{#snippet group(entries: StatusBarItem[], side: "start" | "end", control: Snippet | undefined)}
  <div class={slots.group()}>
    {#if control && side === "start"}<div class={slots.control()} data-status-control="start">{@render control()}</div>{/if}
    {#each entries as item (item.id)}
      {#if item.interactive}
        <button
          type="button"
          class={quietControl({ ink: "inherit", focus: "inset", selected: item.selected ?? false, class: slots.item() })}
          title={item.description}
          aria-pressed={item.selected === undefined ? undefined : item.selected}
          data-status-item={item.id}
          onclick={() => onselect?.(item.id)}
        >
          {@render reading(item)}
        </button>
      {:else}
        <span
          class={statusBar({ size: resolvedSize, selected: item.selected ?? false }).item()}
          title={item.description}
          data-status-item={item.id}
          data-selected={item.selected ? "" : undefined}
        >
          {@render reading(item)}
        </span>
      {/if}
    {/each}
    {#if control && side === "end"}<div class={slots.control()} data-status-control="end">{@render control()}</div>{/if}
  </div>
{/snippet}

<div {...rest} role="group" aria-label={label} class={slots.root({ class: className })} data-size={resolvedSize}>
  {@render group(start, "start", controlStart)}
  {#if end.length > 0 || controlEnd}{@render group(end, "end", controlEnd)}{/if}
</div>
