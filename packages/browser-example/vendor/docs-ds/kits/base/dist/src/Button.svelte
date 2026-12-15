<!--
  Button — a universal Base Primitive: it imports no other Kit component.

  The component owns the native element and behavior, `button.variants.ts`
  owns every class, and the Theme owns every value. Native button and anchor
  attributes pass through rather than being re-declared one by one.

  This is the one canonical Button implementation. Child Kits receive it by
  declaring Base as a parent and compose it through the explicit Base subpath;
  none shadows its name or behavior with a local implementation.
-->
<script lang="ts">
  import { getContext, type Snippet } from "svelte";
  import type { HTMLAnchorAttributes, HTMLButtonAttributes } from "svelte/elements";
  import {
    button,
    buttonSpinner,
    type ButtonSize,
    type ButtonTone,
    type ButtonVariant,
  } from "./button.variants";
  import { checkButtonName } from "./a11y";
  import { CONTROL_SIZE_CONTEXT, resolveControlSize, type ControlSize } from "./core/control-size";
  import type { BuiltinIconName } from "./core/icon";
  import BuiltinIcon from "./internal/BuiltinIcon.svelte";
  import { safeRel } from "./core/link";

  interface Common {
    /** Emphasis. Defaults to `secondary`; choose `primary` for the leading action. */
    variant?: ButtonVariant;
    /** What the action means: the shared tone vocabulary (ADR 0026). Defaults to `neutral`. */
    tone?: ButtonTone;
    /** Control height and padding. Inherits enclosing Card/Toolbar size (`sm`), or defaults to `md`. */
    size?: ButtonSize;
    /** Optional built-in leading icon rendered at the label's glyph scale (hidden while `loading`). */
    icon?: BuiltinIconName;
    /** Waiting state: keep the label, show a spinner, and become inert. */
    loading?: boolean;
    /** Full width, for a control that should fill its column. */
    block?: boolean;
    /** Out of action, using the native state available to each element. */
    disabled?: boolean;
    /** Extra classes, merged over the variant's own. */
    class?: string;
    /** The button's label or content, rendered after the spinner while `loading`. */
    children?: Snippet;
  }

  interface ButtonMode extends Common, Omit<HTMLButtonAttributes, "class" | "disabled"> {
    href?: never;
  }

  interface AnchorMode extends Common, Omit<HTMLAnchorAttributes, "class"> {
    /** Where it goes. Its presence is what makes this an <a>. */
    href: string;
  }

  type Props = ButtonMode | AnchorMode;

  const {
    variant = "secondary",
    tone,
    size,
    icon,
    loading = false,
    block = false,
    disabled = false,
    href,
    // A native button defaults to `button` so placing this control in a form
    // cannot submit by accident. An anchor receives no invented MIME hint.
    type,
    tabindex,
    class: className,
    children,
    ...rest
  }: Props = $props();

  // Wave 5A: an icon-only Button (no text) needs `aria-label` to be announced
  // as anything but "button". Checked once after mount, in development only.
  let element = $state<HTMLElement>();
  $effect(() => {
    checkButtonName("Button", element);
  });

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const resolvedSize = $derived(resolveControlSize(size, groupSize));
  const tag = $derived(href !== undefined ? "a" : "button");
  const inert = $derived(disabled || loading);
  const spinner = $derived(buttonSpinner({ size: resolvedSize }));
  const anchorRel = $derived(
    safeRel(
      (rest as Record<string, unknown>).target as string | undefined,
      (rest as Record<string, unknown>).rel as string | undefined,
    ),
  );
</script>

{#snippet inner()}
  {#if loading}
    <!-- `aria-busy` carries the announcement; the spinner is visual only. -->
    <svg class={spinner.root()} viewBox="0 0 24 24" aria-hidden="true">
      <circle class={spinner.track()} cx="12" cy="12" r="9" stroke-width="3" />
      <path class={spinner.head()} d="M21 12a9 9 0 0 0-9-9" stroke-width="3" stroke-linecap="round" />
    </svg>
  {:else if icon}
    <BuiltinIcon {icon} size="text" data-button-icon aria-hidden="true" class="size-[var(--reddb-glyph-size)] shrink-0" />
  {/if}
  {@render children?.()}
{/snippet}

<!--
  Static branches rather than `<svelte:element>` keep hydration from detaching
  above-the-fold CTA buttons (Svelte 5.57.1) and guarantee `safeRel` on anchors.
-->
{#if tag === "a"}
  <a
    bind:this={element}
    {...(rest as Record<string, unknown>)}
    href={inert ? undefined : href}
    onclick={inert ? undefined : (rest as HTMLAnchorAttributes).onclick}
    {type}
    rel={anchorRel}
    tabindex={inert ? -1 : tabindex}
    class={button({ variant, tone: tone ?? "neutral", size: resolvedSize, block, class: className })}
    aria-busy={loading ? "true" : rest["aria-busy"]}
    aria-disabled={inert ? "true" : rest["aria-disabled"]}
  >
    {@render inner()}
  </a>
{:else}
  <button
    bind:this={element}
    {...(rest as Record<string, unknown>)}
    type={(type as "button" | "reset" | "submit" | undefined) ?? "button"}
    disabled={inert}
    {tabindex}
    class={button({ variant, tone: tone ?? "neutral", size: resolvedSize, block, class: className })}
    aria-busy={loading ? "true" : rest["aria-busy"]}
  >
    {@render inner()}
  </button>
{/if}
