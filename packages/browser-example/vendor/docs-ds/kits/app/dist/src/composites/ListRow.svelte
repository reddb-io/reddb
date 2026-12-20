<!--
  ListRow — a Primitive: it imports no other Kit component.

  The element is derived, never declared: a row with an `href` is a link, a row
  with an `onclick` is a button, and a row with neither is a plain <div>. That
  is the whole behavior, and it is what stops the two failure modes a list of
  rows usually has — a <div> with a click handler that no keyboard can reach,
  and a row wearing hover and focus styling that does nothing at all.

  The leading and trailing rails are snippets so a caller can put a Badge, a
  Kbd or an avatar in them without this component importing any of those and
  becoming a Composite. A control that acts on its own (a pin, an archive
  button) goes in `action`: an interactive row then becomes a container whose
  link or button stretches over the whole row, and the action sits beside it,
  so pressing the action never activates the row and no button nests in another.

  With `expanded` (or `onexpandedchange`) the row is a disclosure: a <button>
  with `aria-expanded` whose press toggles, and a chevron at its end. That is
  how a `group` header folds the rows under it; `count` and `action` sit
  beside the chevron, the action still never toggling.
-->
<script lang="ts">
  import type { ListRowContract } from "../core/contracts/listrow";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Icon, quietControl } from "@reddb-io/design-system/base";
  import { listRow, listRowLeadingWidth, listRowSize } from "./list-row.variants";

  interface Props extends ListRowContract, Omit<HTMLAttributes<HTMLElement>, keyof ListRowContract | "class" | "title"> {
    /** Before the text: an icon, an avatar, a status dot. */
    leading?: Snippet;
    /** After the text, pushed to the end of the row. */
    trailing?: Snippet;
    /** A control at the row's end that acts on its own and never activates the row. */
    action?: Snippet;
    /** Full control over the text block. Replaces `title`/`description`. */
    children?: Snippet;
    /** Called with the next state when the row, as a disclosure, toggles. */
    onexpandedchange?: (expanded: boolean) => void;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    title,
    description,
    href,
    size,
    variant = "list",
    selected = false,
    disabled = false,
    inert = false,
    depth = 0,
    count,
    expanded = $bindable(),
    leadingWidth,
    onexpandedchange,
    leading,
    trailing,
    action,
    children,
    class: className,
    ...rest
  }: Props = $props();

  // A row that folds the rows under it is a disclosure button.
  const disclosure = $derived(expanded !== undefined || onexpandedchange !== undefined);
  const open = $derived(expanded ?? true);
  const tag = $derived(href !== undefined ? "a" : rest.onclick || disclosure ? "button" : "div");
  const interactive = $derived(tag !== "div");
  // With an action, the root is a container and the link or button is inside it.
  const split = $derived(interactive && action !== undefined);
  // A link needs its destination; a button must not submit the form it happens
  // to stand in, exactly as Button defaults. A disabled link has no destination.
  // An inert row keeps its element, so focus stays put, but drops its destination
  // and its press, and says so with `aria-disabled` without the disabled fade.
  const locked = $derived(disabled || inert);
  const native = $derived(
    tag === "a"
      ? { href: locked ? undefined : href, "aria-disabled": locked ? ("true" as const) : undefined, onclick: inert ? undefined : rest.onclick }
      : tag === "button"
        ? {
            type: "button" as const,
            disabled,
            "aria-disabled": inert ? ("true" as const) : undefined,
            "aria-expanded": disclosure ? open : undefined,
            onclick: inert ? undefined : press,
          }
        : { "aria-disabled": disabled ? ("true" as const) : undefined },
  );

  function press(event: MouseEvent & { currentTarget: EventTarget & HTMLElement }): void {
    if (disclosure) {
      // `open` re-derives once `expanded` is set, so take the next state first.
      const next = !open;
      expanded = next;
      onexpandedchange?.(next);
    }
    (rest.onclick as ((event: MouseEvent) => void) | undefined)?.(event);
  }

  const resolvedSize = $derived(listRowSize(size, variant));
  const slots = $derived(listRow({ size: resolvedSize, variant, interactive, selected, split, inert }));
  const rootClass = $derived(
    interactive
      ? quietControl({ ink: "inherit", selected, class: slots.root({ class: className }) })
      : slots.root({ class: [disabled && "opacity-50", className] }),
  );
  const indent = $derived(Math.max(0, Math.floor(depth)));
</script>

{#snippet content()}
  {#if indent > 0}
    <span
      class={slots.indent()}
      aria-hidden="true"
      style:width={`calc(${indent} * var(--reddb-spatial-inset-md))`}
    ></span>
  {/if}
  {#if disclosure}{@render chevron()}{/if}
  {#if leading || leadingWidth}
    <span class={slots.leading()} style:width={leadingWidth ? listRowLeadingWidth(leadingWidth) : undefined}>{@render leading?.()}</span>
  {/if}

  <span class={slots.text()}>
    {#if children}
      {@render children()}
    {:else}
      {#if title}<span class={slots.title()}>{title}</span>{/if}
      {#if description}<span class={slots.description()}>{description}</span>{/if}
    {/if}
  </span>

  {#if trailing || count !== undefined}
    <span class={slots.trailing()}>
      {#if count !== undefined}<span class={slots.count()}>{count}</span>{/if}
      {@render trailing?.()}
    </span>
  {/if}
{/snippet}

{#snippet chevron()}
  <span class={slots.indicator()} data-expanded={open} aria-hidden="true"><Icon icon="chevron-down" size="sm" aria-hidden="true" /></span>
{/snippet}

{#if split}
  <div
    class={rootClass}
    data-size={resolvedSize}
    data-variant={variant}
    data-inert={inert || undefined}
    aria-disabled={disabled ? "true" : undefined}
  >
    <svelte:element
      this={tag}
      {...rest}
      {...native}
      class={quietControl({ ink: "inherit", focus: "inset", class: slots.main() })}
      data-list-row-target
      aria-current={selected && tag === "a" ? "true" : undefined}
    >
      {@render content()}
    </svelte:element>
    <span class={slots.action()}>{@render action!()}</span>
  </div>
{:else}
  <svelte:element
    this={tag}
    {...rest}
    {...native}
    class={interactive
      ? quietControl({ ink: "inherit", selected, class: slots.root({ class: className }) })
      : slots.root({ class: [disabled && "opacity-50", className] })}
    data-size={resolvedSize}
    data-variant={variant}
    data-inert={inert || undefined}
    aria-current={selected && tag === "a" ? "true" : undefined}
  >
    {@render content()}
    {#if action}<span class={slots.action()}>{@render action()}</span>{/if}
  </svelte:element>
{/if}
