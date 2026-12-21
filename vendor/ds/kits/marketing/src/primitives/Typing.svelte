<!--
  A terminal-style text reveal whose text is never partial. The whole string is
  in the served HTML and in the accessibility tree from the first byte: the
  animation only changes which part of it is painted. The unrevealed rest stays
  in flow at zero opacity, so the line also reserves its final width and the
  reveal never reflows the layout around it.
-->
<script lang="ts">
 import {animateTyping} from "../core/text-sequence";
 import type {TypingContract} from "../core/contracts/typing";
  import { useReducedMotion } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLSpanElement>, "children">, keyof TypingContract>, TypingContract {
    /** Extra classes applied to the root `span` that wraps the text and the cursor. */
    class?: string;
  }

  const {
    text,
    interval = 50,
    delay = 0,
    cursor = true,
    class: className,
    ...rest
  }: Props = $props();
  const reducedMotion = useReducedMotion();
  let visibleCount = $state(0);
  const visibleText = $derived(text.slice(0, visibleCount));
  const pendingText = $derived(text.slice(visibleCount));

  $effect(() => animateTyping(text, interval, delay, reducedMotion.current, count => visibleCount = count));

</script>

<span
  {...rest}
  data-typing
  data-typing-complete={visibleCount === text.length ? "" : undefined}
  class={className}
><span data-typing-text>{visibleText}</span>{#if cursor}<span data-typing-cursor aria-hidden="true">▌</span>{/if}<span
    data-typing-pending
    class="opacity-0">{pendingText}</span></span>
