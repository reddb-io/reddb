<script lang="ts">
  import { onMount } from "svelte";
  import Button from "./Button.svelte";
  import Icon, { type IconGlyph } from "./Icon.svelte";
  import Tooltip from "./Tooltip.svelte";
  import type { BuiltinIconName } from "./core/icon";
  import { connectToolbar, partitionActions, toolbarLayout, type ExpandableToolbarContract, type ToolbarAction, type ToolbarSide } from "./core/expandable-toolbar";
  import { expandableToolbar } from "./expandable-toolbar.variants";

  interface Props extends ExpandableToolbarContract {
    /** Ordered commands, nearest the outside edge first. */
    actions: readonly ToolbarAction<IconGlyph>[];
    /** Glyph for the preview and collapsed states. */
    triggerIcon?: IconGlyph | BuiltinIconName;
    /** Glyph for dismissing the pinned toolbar. */
    closeIcon?: IconGlyph | BuiltinIconName;
    /** Notify the host when the trigger pins or dismisses the toolbar. */
    onpinnedchange?: (value: boolean) => void;
    /** Report preview and pinned visibility together. */
    onopenchange?: (value: boolean) => void;
  }

  let {
    label, actions, direction = "auto", mode = "overlay", radius = "theme", visibleActions = 0,
    triggerIcon = "plus", closeIcon = "x", pinLabel = "Pin toolbar", collapseLabel = "Collapse toolbar",
    pinned = $bindable(false), onpinnedchange, onopenchange,
  }: Props = $props();

  const id = $props.id();
  let root: HTMLDivElement;
  let autoSide = $state<ToolbarSide>("left");
  let preview = $state(false);
  const side = $derived(direction === "auto" ? autoSide : direction);
  const [fixed, extra] = $derived(partitionActions(actions, visibleActions));
  const open = $derived(extra.length > 0 && (preview || pinned));
  const layout = $derived(toolbarLayout(fixed, extra, side, open, mode));
  const styles = $derived(expandableToolbar({ side, mode, radius, open, pinned }));
  $effect(() => { onopenchange?.(open); });
  onMount(() => connectToolbar(root, value => preview = value, value => {
    pinned = value;
    onpinnedchange?.(value);
  }, value => autoSide = value));
</script>

{#snippet commands(items: readonly ToolbarAction<IconGlyph>[], offset: number)}
  {#each items as action, index (action.id)}
    {#if index && items[index - 1]?.group !== action.group}
      <span aria-hidden="true" class={styles.divider()}></span>
    {/if}
    <Tooltip label={action.label} content={action.tooltip ?? action.label} aria-pressed={action.pressed}
      disabled={action.disabled} class={styles.control({ cap: layout.cap(offset + index) })} onclick={() => action.run()}>
      <Icon icon={action.icon} size="md" />
    </Tooltip>
  {/each}
{/snippet}

<div bind:this={root} role="group" aria-label={label} class={styles.root()} data-expandable-toolbar
  style:width={layout.width} data-radius={radius} data-direction={side} data-mode={mode} data-open={open} data-pinned={pinned}>
  <div data-toolbar-surface="" class={styles.surface()}>
    {@render commands(fixed, 0)}
    <Button data-trigger variant="ghost" size="md" aria-expanded={open} aria-controls={id}
      aria-label={pinned ? collapseLabel : pinLabel} aria-pressed={pinned}
      class={styles.control({ cap: layout.cap(fixed.length), class: !extra.length && "hidden" })} disabled={!extra.length}>
      <Icon icon={pinned ? closeIcon : triggerIcon} size="md" />
    </Button>
    <div {id} class={styles.reveal()} inert={!open} aria-hidden={!open}>
      <div class={styles.row()}>{@render commands(extra, fixed.length + 1)}</div>
    </div>
  </div>
</div>
