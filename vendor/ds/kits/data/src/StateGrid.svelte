<script module lang="ts">
  export type { StateCell } from "./operational";
</script>

<script lang="ts">
  import { StatusIndicator, quietControl } from "@reddb-io/design-system/base";
  import type { StateGridContract } from "./core/contracts/stategrid";
  import { uniqueEntities, stateCellWidth } from "./operational";
  import { stateGrid } from "./state-grid.variants";
  import { RippleTracker, ripple, rippleCells } from "./core/ripple";
  interface Props extends StateGridContract {
    /** Additional root classes. */
    class?: string;
  }
  let {
    label,
    items,
    cellWidth = 12,
    selected = null,
    interactive = false,
    onselectedchange,
    emptyLabel = "No entities",
    size = "md",
    class: className,
  }: Props = $props();
  const s = $derived(stateGrid({ size }));
  const cells = $derived(uniqueEntities(items, "StateGrid"));
  const width = $derived(stateCellWidth(cellWidth));
  // Cells that change state together re-enter outward from the selected cell.
  const tracker = new RippleTracker<string, string>();
  let list = $state<HTMLUListElement>();
  $effect(() => {
    const changes = tracker.update(cells.map((item) => [item.id, item.state] as const));
    if (list) ripple(rippleCells(list), changes.changed, changes.arrived, selected);
  });
</script>

<div data-state-grid class={s.root({ class: className })}>
  {#if cells.length}<ul
      bind:this={list}
      aria-label={label}
      class={s.grid()}
      style:grid-template-columns={`repeat(auto-fit, minmax(min(100%, ${width}ch), 1fr))`}
    >
      {#each cells as item (item.id)}<li
          class={s.item()}
          data-entity-id={item.id}
          data-state={item.state}
        >
          {#if interactive}<button
              type="button"
              disabled={item.disabled}
              aria-pressed={selected === item.id}
              onclick={() => onselectedchange?.(item.id)}
              class={quietControl({
                class: [
                  s.cell(),
                  "w-full",
                  selected === item.id ? s.selected() : "",
                ].join(" "),
              })}
              ><span class={s.title()}>{item.label}</span><StatusIndicator
                label={item.state}
                tone={item.tone}
              />{#if item.description}<span class={s.description()}
                  >{item.description}</span
                >{/if}</button
            >{:else}<div class={s.cell()}>
              <span class={s.title()}>{item.label}</span><StatusIndicator
                label={item.state}
                tone={item.tone}
              />{#if item.description}<span class={s.description()}
                  >{item.description}</span
                >{/if}
            </div>{/if}
        </li>{/each}
    </ul>{:else}<p aria-label={label} class={s.description()}>{emptyLabel}</p>{/if}
</div>
