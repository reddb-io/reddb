<script lang="ts">
 import type {FlipCardContract} from "../core/contracts/flipcard";
  import { tick } from "svelte";
  import type { Snippet } from "svelte";
  import { Button, Card } from "@reddb-io/design-system/base";
  import type { CardPadding, CardVariant } from "@reddb-io/design-system/base";
  import { flipCard } from "./lab-interactions.variants";

  interface Props extends FlipCardContract {
    /** Caller-owned overview. Links and controls remain native. */
    front: Snippet;
    /** Caller-owned details, excluded from focus and accessibility until shown. */
    back: Snippet;
    /** Reports a user change to the visible side. */
    onflippedchange?: (flipped: boolean) => void;
    /** Classes merged onto the outer group. */
    class?: string;
  }
  let { label, front, back, flipped = $bindable(false), onflippedchange,
    flipLabel = "Show details", returnLabel = "Back to overview", disabled = false,
    variant = "outline", padding = "md", class: className, cardClass }: Props = $props();
  const id = $props.id();
  const styles = flipCard();
  let frontElement: HTMLDivElement | undefined;
  let backElement: HTMLDivElement | undefined;
  let controls: HTMLDivElement | undefined;

  // Restore focus before a caller-driven side change makes its old content inert.
  $effect.pre(() => {
    const outgoing = flipped ? frontElement : backElement;
    if (outgoing?.contains(document.activeElement)) {
      void tick().then(() => controls?.querySelector("button")?.focus({ preventScroll: true }));
    }
  });
  function toggle() {
    if (disabled) return;
    flipped = !flipped;
    onflippedchange?.(flipped);
  }
</script>

<div data-flip-card data-flipped={flipped} role="group" aria-label={label} class={styles.root({ class: className })}>
  <div class={styles.viewport()}>
    <div class={styles.turn({ class: flipped ? "[transform:rotateY(180deg)]" : "[transform:rotateY(0deg)]" })}>
      <div bind:this={frontElement} data-flip-face="front" inert={flipped} aria-hidden={flipped}
        class={styles.face({ class: flipped ? "motion-reduce:invisible" : "" })}>
        <Card {variant} {padding} class={styles.surface({ class: cardClass })}>{@render front()}</Card>
      </div>
      <div bind:this={backElement} id={`${id}-details`} data-flip-face="back" inert={!flipped} aria-hidden={!flipped}
        class={styles.face({ class: `[transform:rotateY(180deg)] ${!flipped ? "motion-reduce:invisible" : ""}` })}>
        <Card {variant} {padding} class={styles.surface({ class: cardClass })}>{@render back()}</Card>
      </div>
    </div>
  </div>
  <div bind:this={controls} class={styles.controls()}>
    <Button variant="secondary" {disabled} aria-expanded={flipped} aria-controls={`${id}-details`} onclick={toggle}>
      {flipped ? returnLabel : flipLabel}
    </Button>
  </div>
</div>
