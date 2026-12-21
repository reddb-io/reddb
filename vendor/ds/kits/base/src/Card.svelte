<!-- A universal bounded surface whose section spacing follows local Density. -->
<script lang="ts">
  import { setContext, type Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { CONTROL_SIZE_CONTEXT } from "./core/control-size";
  import Icon, { type IconGlyph } from "./Icon.svelte";
  import Image, { type ImageAsset } from "./Image.svelte";
  import LoadingSpinner from "./internal/LoadingSpinner.svelte";
  import { releaseFlourish } from "./core/flourish";
  import {
    card,
    CARD_RATIO_VALUES,
    type CardActionsAlign,
    type CardMediaFit,
    type CardMediaPosition,
    type CardMediaRatio,
    type CardMediaSpan,
    type CardOrientation,
    type CardPadding,
    type CardTone,
    type CardVariant,
  } from "./card.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class" | "title"> {
    /** Edge treatment. Defaults to `outline`. */
    variant?: CardVariant;
    /** Lift the Card onto the raised elevation level. */
    raised?: boolean;
    /** Retain the Card content while announcing background work. */
    busy?: boolean;
    /** Text announced while `busy`, naming what is loading. Defaults to `Loading card content`. */
    busyLabel?: string;
    /** Hides the busy text visually while keeping it announced to assistive technology. */
    busyLabelHidden?: boolean;
    /**
     * What the Card means: the shared tone vocabulary, each on its
     * Feedback Role's surface and paired readable foreground. Defaults to
     * `neutral`.
     */
    tone?: CardTone;
    /** Density-owned inset applied to every section. Defaults to `md`. */
    padding?: CardPadding;
    /** Main-axis alignment for footer actions. Defaults to `end`. */
    actionsAlign?: CardActionsAlign;
    /** Media/content arrangement. Defaults to `vertical`. */
    orientation?: CardOrientation;
    /** How media fills its ratio-bound region without distortion. Defaults to `cover`. */
    fit?: CardMediaFit;
    /** Focal position retained when covered media crops. Defaults to `center`. */
    position?: CardMediaPosition;
    /** Aspect ratio of the media region. Defaults to `16/9`. */
    ratio?: CardMediaRatio;
    /** Media width or layering treatment. Defaults to `two-fifths`. */
    span?: CardMediaSpan;
    /** Header title, rendered when no `header` snippet is given. */
    title?: string;
    /** Decorative glyph rendered beside the title through the DS Icon contract. */
    icon?: IconGlyph;
    /** Supporting line under the title. */
    description?: string;
    /** Full control over the header. Replaces `icon`, `title`, `description`, and `headerActions`. */
    header?: Snippet;
    /** Optional action controls rendered at the trailing edge of the standard Card header. */
    headerActions?: Snippet;
    /** Caller-owned media rendered as a vertical band, horizontal lead, or background. */
    media?: Snippet;
    /**
     * The media as an image the app's pipeline produced, rendered through the Base Image inside the
     * media region with the Card's `fit` and `position`; ignored when a `media` snippet is given.
     */
    image?: ImageAsset;
    /** The `image` is the page's Largest Contentful Paint: fetched eagerly at high priority. */
    priority?: boolean;
    /** Caller-owned actions or content rendered after the body. */
    footer?: Snippet;
    /** Extra classes merged onto the canonical surface. */
    class?: string;
    /** The Card body, rendered between the header and the footer. */
    children?: Snippet;
  }

  const {
    variant = "outline",
    raised = false,
    busy = false,
    busyLabel = "Loading card content",
    busyLabelHidden = false,
    tone = "neutral",
    padding = "md",
    actionsAlign = "end",
    orientation = "vertical",
    fit = "cover",
    position = "center",
    ratio = "16/9",
    span = "two-fifths",
    title,
    icon,
    description,
    header,
    headerActions,
    media,
    image,
    priority = false,
    footer,
    class: className,
    children,
    ...rest
  }: Props = $props();

  setContext(CONTROL_SIZE_CONTEXT, "sm");

  const slots = $derived(
    card({ variant, raised, tone, padding, actionsAlign, orientation, fit, position, ratio, span }),
  );
  // The media region's ratio as a number, so an `image` reserves the same box.
  const hasMedia = $derived(Boolean(media ?? image));
  const hasHeader = $derived(Boolean(header ?? headerActions ?? icon ?? title ?? description));
  // A raised Card is one to pick: released, it springs a little past its size
  // at expressive and playful (a press on a control inside it is the control's).
  let element = $state<HTMLDivElement>();
  $effect(() => (raised && element ? releaseFlourish(element) : undefined));
</script>

{#snippet sections()}
  {#if hasHeader}
    <div data-card-header class={slots.header()}>
      {#if header}
        {@render header()}
      {:else if headerActions}
        <div class={slots.headerRow()}>
          <div class={slots.headerMeta()}>
            {#if icon}
              <div data-card-title-row class={slots.titleRow()}>
                <Icon {icon} size="text" aria-hidden="true" class={slots.icon()} />
                {#if title}<p data-card-title class={slots.title()}>{title}</p>{/if}
              </div>
            {:else if title}
              <p data-card-title class={slots.title()}>{title}</p>
            {/if}
            {#if description}<p data-card-description class={slots.description()}>{description}</p>{/if}
          </div>
          <div data-card-header-actions class={slots.headerActions()}>{@render headerActions()}</div>
        </div>
      {:else}
        {#if icon}
          <div data-card-title-row class={slots.titleRow()}>
            <Icon {icon} size="text" aria-hidden="true" class={slots.icon()} />
            {#if title}<p data-card-title class={slots.title()}>{title}</p>{/if}
          </div>
        {:else if title}
          <p data-card-title class={slots.title()}>{title}</p>
        {/if}
        {#if description}<p data-card-description class={slots.description()}>{description}</p>{/if}
      {/if}
    </div>
  {/if}

  <div data-card-body class={slots.body()}>
    {#if busy}
      <LoadingSpinner
        label={busyLabel}
        labelHidden={busyLabelHidden}
        size="sm"
        class="mb-[var(--reddb-spatial-gap-sm)]"
        data-card-busy
      />
    {/if}
    {@render children?.()}
  </div>

  {#if footer}
    <div data-card-footer class={slots.footer()}>{@render footer()}</div>
  {/if}
{/snippet}

{#snippet mediaRegion()}
  <div
    data-card-media
    data-card-media-fit={fit}
    data-card-media-position={position}
    data-card-media-ratio={ratio}
    data-card-media-span={span}
    class={slots.media()}
  >
    {#if media}
      {@render media()}
    {:else if image}
      <Image
        {...image}
        ratio={image.ratio ?? (ratio === "auto" ? undefined : CARD_RATIO_VALUES[ratio])}
        {fit}
        {position}
        {priority}
        class="size-full"
      />
    {/if}
    {#if span === "background"}
      <span
        data-background-media-scrim="strong"
        aria-hidden="true"
        class="pointer-events-none absolute inset-0 bg-background/80"
      ></span>
    {/if}
  </div>
{/snippet}

<div
  bind:this={element}
  {...(rest as Record<string, unknown>)}
  data-card
  data-raised={raised || undefined}
  data-tone={tone}
  data-card-orientation={orientation}
  aria-busy={busy || rest["aria-busy"]}
  class={slots.root({ class: className })}
>
  {#if hasMedia && span === "background"}
    {@render mediaRegion()}
    <div data-card-content class={slots.content()}>{@render sections()}</div>
  {:else if hasMedia}
    <div data-card-layout class={slots.layout()}>
      {@render mediaRegion()}
      <div data-card-content class={slots.content()}>{@render sections()}</div>
    </div>
  {:else}
    {@render sections()}
  {/if}
</div>
