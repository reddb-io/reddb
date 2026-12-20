<!--
  WindowControls — minimize, maximize or restore, and close for a desktop window
  that draws its own title bar. Put it at the trailing end of the Navbar; the
  host (Tauri, Electron) acts on the callbacks. A browser page never shows it.
-->
<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { windowControls } from "./window-controls.variants";
  import { type WindowControlAction, type WindowControlsContract, windowControlButtons } from "./core/contracts/windowcontrols";
  import BuiltinIcon from "./internal/BuiltinIcon.svelte";
  import Tooltip from "./Tooltip.svelte";

  interface Props extends WindowControlsContract, Omit<HTMLAttributes<HTMLDivElement>, "class" | "children" | "onclose"> {
    /** Called with the button pressed: `minimize`, `maximize`, `restore` or `close`. */
    onaction?: (action: WindowControlAction, event: MouseEvent) => void;
    /** Additional classes for the group. */
    class?: string;
  }

  let { maximized = false, minimizable = true, maximizable = true, label = "Window", minimizeLabel, maximizeLabel, restoreLabel, closeLabel, onaction, class: extra, ...rest }: Props = $props();
  const styles = windowControls();
  const buttons = $derived(windowControlButtons({ maximized, minimizable, maximizable, minimizeLabel, maximizeLabel, restoreLabel, closeLabel }));
</script>

<div {...rest} role="group" aria-label={label} data-window-controls class={styles.root({ class: extra })}>
  {#each buttons as item (item.action)}
    <Tooltip content={item.label}>
      {#snippet child({ props: trigger })}
        <button {...trigger} type="button" aria-label={item.label} data-window-control={item.action} class={item.action === "close" ? styles.button({ class: styles.close() }) : styles.button()} onclick={event => onaction?.(item.action, event)}>
          <BuiltinIcon icon={item.icon} size="md" aria-hidden="true" class={styles.glyph()} />
        </button>
      {/snippet}
    </Tooltip>
  {/each}
</div>
