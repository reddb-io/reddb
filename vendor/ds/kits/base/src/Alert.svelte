<!--
  Alert — a universal Base Primitive for one message and what it means.

  Neutral, info, success and warning are polite status updates. Danger is an
  assertive error alert. The component fixes that semantic behavior while the
  Theme owns the replaceable Brand-material mapping behind each tone.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { alert, type AlertSize } from "./alert.variants";
  import { feedbackTone, feedbackAnnouncement } from "./core/feedback";
  import type { Tone } from "./tone";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class" | "role" | "title"> {
    /** What the message means: the shared tone vocabulary. Defaults to `neutral`. */
    tone?: Tone;
    /** `xs`, `sm`, `md` (default) or `lg`: the inset and type role, each relative to Density. */
    size?: AlertSize;
    /** Optional visible heading; this is message content, not the native title tooltip. */
    title?: string;
    /** Extra classes, merged over the canonical tone appearance. */
    class?: string;
    /**
     * The message body, rendered below the optional `title`. Nothing is rendered for it when
     * omitted.
     */
    children?: Snippet;
  }

  const { tone, size = "md", title, class: className, children, ...rest }: Props = $props();
  const resolvedTone = $derived<Tone>(feedbackTone(tone));
  const announcementRole = $derived(feedbackAnnouncement(resolvedTone));
</script>

<div
  {...(rest as Record<string, unknown>)}
  role={announcementRole}
  data-tone={resolvedTone}
  data-size={size}
  class={alert({ tone: resolvedTone, size, class: className })}
>
  {#if title}<p class="font-medium">{title}</p>{/if}
  {#if children}
    <div class={title ? "mt-[var(--reddb-spatial-gap-sm)]" : undefined}>{@render children()}</div>
  {/if}
</div>
