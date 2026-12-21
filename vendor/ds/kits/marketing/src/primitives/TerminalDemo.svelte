<!--
  Sequential terminal proof with complete text and a reduced-motion fallback.
  Every line and the answer are in the served HTML and the accessibility tree
  from the first byte; the sequence only changes what is painted. Untyped text
  stays in flow at zero opacity, so the window holds its final size instead of
  growing line by line.
-->
<script module lang="ts">
export * from "../core/models/terminaldemo";
</script>

<script lang="ts">
 import {animateTerminal} from "../core/text-sequence";
import type {TerminalDemoLineKind,TerminalDemoLine,TerminalDemoAnswer} from "../core/models/terminaldemo";
 import type {TerminalDemoContract} from "../core/contracts/terminaldemo";
  import { useReducedMotion } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "class">, keyof TerminalDemoContract>, TerminalDemoContract {
    /** Extra classes merged over the root element's own. */
    class?: string;
  }

  const {
    label = "live",
    lines,
    answer,
    typeSpeed = 18,
    initialDelay = 250,
    class: className,
    ...rest
  }: Props = $props();
  const reducedMotion = useReducedMotion();
  let visibleChars = $state<number[]>([]);
  let currentLine = $state(-1);
  let answerVisible = $state(false);

  function wait(milliseconds: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
  }

  $effect(() => animateTerminal(lines, answer, typeSpeed, initialDelay, reducedMotion.current, state => { visibleChars = state.chars; currentLine = state.current; answerVisible = state.answer; }));

</script>

<div
  {...(rest as Record<string, unknown>)}
  data-terminal-demo
  class={`border border-muted bg-background text-foreground shadow-elevation-overlay ${className ?? ""}`}
>
  <div class="flex items-center gap-[var(--reddb-spatial-gap-sm)] border-b border-muted p-[var(--reddb-spatial-inset-sm)] font-code text-eyebrow uppercase text-ink-muted">
    <span class="h-2 w-2 rounded-full bg-feedback-success-foreground" aria-hidden="true"></span>
    <span>{label}</span>
  </div>

  <div class="min-h-24 overflow-x-auto p-[var(--reddb-spatial-inset-md)] font-code text-caption">
    <div class="space-y-[var(--reddb-spatial-gap-sm)]">
      {#each lines as line, index}
        {@const typed = visibleChars[index] ?? 0}
        <p
          data-terminal-demo-line={index <= currentLine ? "typed" : "pending"}
          class={`m-0 min-h-[1lh] whitespace-pre-wrap ${line.kind === "muted" ? "text-ink-muted" : ""} ${line.kind === "ask" ? "border-s-2 border-primary bg-state-subtle p-[var(--reddb-spatial-inset-sm)]" : ""} ${index <= currentLine ? "" : "opacity-0"}`}
        >
          {#if line.kind === "prompt" || line.kind === "ask"}<span class="text-ink-muted" aria-hidden="true">red&gt; </span>{/if}<span data-terminal-demo-typed>{line.text.slice(0, typed)}</span>{#if index === currentLine && typed < line.text.length}<span class="motion-safe:animate-pulse reddb-motion-loop" aria-hidden="true">▌</span>{/if}<span class="opacity-0">{line.text.slice(typed)}</span>
        </p>
      {/each}
    </div>

    {#if answer !== undefined}
      <div
        data-terminal-demo-answer={answerVisible ? "visible" : "pending"}
        class={`mt-[var(--reddb-spatial-gap-md)] border border-muted bg-state-subtle p-[var(--reddb-spatial-inset-md)] transition-opacity duration-200 motion-reduce:transition-none ${answerVisible ? "opacity-100" : "opacity-0"}`}
      >
        <p class="m-0 font-medium text-foreground">{answer.title}</p>
        <p class="mb-0 mt-[var(--reddb-spatial-gap-sm)] text-ink-muted">{answer.body}</p>
      </div>
    {/if}
  </div>
</div>
