<!-- One authored message composed from canonical Avatar and MediaObject contracts; a conversation turn when it names its speaker and status (ADR 0059). -->
<script lang="ts">
  import type { ChatMessageContract } from "../core/contracts/chatmessage";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Avatar, Button, MediaObject } from "@reddb-io/design-system/base";
  import { chatMessage } from "./chat-message.variants";

  interface Props extends ChatMessageContract, Omit<HTMLAttributes<HTMLElement>, keyof ChatMessageContract | "children" | "class"> {
    /** Caller-owned message body; the caller renders markdown or code (ADR 0059). */
    children: Snippet;
    /** Optional caller-owned destinations and controls after the body. */
    actions?: Snippet;
    /** Called when the person retries an errored turn. */
    onretry?: () => void;
    /** Extra classes, merged over the root slot's own, onto the `article` element. */
    class?: string;
  }

  const {
    author,
    avatarSrc,
    avatarFallback,
    datetime,
    time,
    speaker = "user",
    status = "complete",
    retryLabel = "Retry",
    cancelledLabel = "Stopped",
    children,
    actions,
    onretry,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(chatMessage({ speaker }));
  const label = $derived(rest["aria-label"] ?? `Message from ${author}`);

  // One announcement when a streamed turn completes, never token by token.
  let announcement = $state("");
  let previous: string | undefined;
  $effect(() => {
    if (previous === "streaming" && status === "complete") announcement = `${author} finished replying.`;
    previous = status;
  });
</script>

<article
  {...rest}
  data-chat-message
  data-speaker={speaker}
  data-status={status}
  aria-label={label}
  aria-busy={status === "streaming" ? "true" : undefined}
  class={styles.root({ class: className })}
>
  <MediaObject contentClass={styles.content()}>
    {#snippet media()}
      <Avatar src={avatarSrc} name={author} fallback={avatarFallback} />
    {/snippet}

    <header data-chat-message-header class={styles.header()}>
      <span data-chat-message-author class={styles.author()}>{author}</span>
      <time {datetime} class={styles.time()}>{time}</time>
    </header>
    <div data-chat-message-body class={styles.body()}>{@render children()}</div>
    {#if status === "cancelled"}<p data-chat-message-note class={styles.note()}>{cancelledLabel}</p>{/if}
    {#if actions || (status === "error" && onretry)}
      <footer data-chat-message-actions class={styles.actions()}>
        {#if status === "error" && onretry}<Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}
        {#if actions}{@render actions()}{/if}
      </footer>
    {/if}
  </MediaObject>
  <span role="status" class={styles.announcement()}>{announcement}</span>
</article>
