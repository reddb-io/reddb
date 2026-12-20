<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { fieldProgress, fieldShown, fieldValueText } from "./core/field-progress";
  import { valueTicker } from "./core/value-ticker";
  import {
    LOADING_INDICATOR_BEATS,
    LOADING_INDICATOR_FIELD,
    loadingIndicator,
    type LoadingIndicatorSize,
    type LoadingIndicatorVariant,
  } from "./loading-indicator.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class"> {
    /** What is being waited for. */
    label?: string;
    /** Spinner and label size: `sm`, `md` (the default) or `lg`. Beside its label the spinner follows the label's type role; with the label hidden it keeps the Density Icon size. */
    size?: LoadingIndicatorSize;
    /** Keep the announcement while visually hiding its sentence. */
    labelHidden?: boolean;
    /** How the wait is drawn: `spinner` (the default), `dots`, `bars`, `orbit` or the RedDB `field`, the brand's file silhouette filling with red. Each becomes one slow pulse under reduced motion. */
    variant?: LoadingIndicatorVariant;
    /** With `variant="field"`, how much is done, 0 to 1, clamped: the field fills with red up to it and the indicator becomes a progress bar. Each new value counts in on the motion level's settle time; calm and reduced motion step to it. Omitted, the field loops as an indeterminate wait. Other variants ignore it. */
    value?: number;
    /** With a `value`, the announced progress text (`aria-valuetext`), such as "42%" or "3 of 7 tables". Defaults to the rounded percentage. */
    valueText?: string;
    /** Extra classes merged onto the indicator root. */
    class?: string;
  }

  const {
    label = "Loading…",
    size = "md",
    labelHidden = false,
    variant = "spinner",
    value,
    valueText,
    class: className,
    ...rest
  }: Props = $props();

  const determinate = $derived(variant === "field" && typeof value === "number");
  const progress = $derived(typeof value === "number" ? fieldProgress(value) : 0);
  const slots = $derived(loadingIndicator({ size, labelHidden, variant, determinate }));
  const beats = $derived(variant === "dots" || variant === "bars" ? LOADING_INDICATOR_BEATS[variant] : 0);

  // Counts the fill toward each new value on the level's settle time, painting
  // only the custom property; the fill never shows more than is done.
  function fill(node: SVGSVGElement, target: number) {
    let goal = target;
    const ticker = valueTicker(node, (reading) =>
      node.style.setProperty("--reddb-field-fill", String(fieldShown(reading, goal))),
    );
    ticker.update(target);
    return {
      update(next: number) {
        goal = next;
        ticker.update(next);
      },
      destroy() {
        ticker.destroy();
      },
    };
  }
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-loading-indicator
  class={slots.root({ class: className })}
  role={determinate ? "progressbar" : "status"}
  aria-live={determinate ? undefined : "polite"}
  aria-busy={determinate ? progress < 1 : true}
  aria-label={determinate ? label : undefined}
  aria-valuemin={determinate ? 0 : undefined}
  aria-valuemax={determinate ? 100 : undefined}
  aria-valuenow={determinate ? Math.round(progress * 100) : undefined}
  aria-valuetext={determinate ? (valueText ?? fieldValueText(progress)) : undefined}
>
  {#if beats}
    <span class={slots.spinner()} aria-hidden="true" data-loading-variant={variant}>
      {#each { length: beats } as _, index (index)}
        <span class={slots.beat()} style:--reddb-loader-index={index}></span>
      {/each}
    </span>
  {:else if variant === "field" && determinate}
    <svg
      class={slots.spinner()}
      viewBox="-4 -4 108 108"
      aria-hidden="true"
      data-loading-variant={variant}
      data-field-progress
      style:--reddb-field-value={progress}
      use:fill={progress}
    >
      <path class={slots.head()} d={LOADING_INDICATOR_FIELD} />
      <path
        class={slots.track()}
        d={LOADING_INDICATOR_FIELD}
        pathLength="100"
        stroke-width="6"
        stroke-linejoin="round"
      />
    </svg>
  {:else if variant === "field"}
    <svg class={slots.spinner()} viewBox="-4 -4 108 108" aria-hidden="true" data-loading-variant={variant}>
      <path class={slots.head()} d={LOADING_INDICATOR_FIELD} />
      <path
        class={slots.track()}
        d={LOADING_INDICATOR_FIELD}
        pathLength="100"
        stroke-width="6"
        stroke-linejoin="round"
      />
    </svg>
  {:else}
    <svg class={slots.spinner()} viewBox="0 0 24 24" aria-hidden="true" data-loading-variant={variant}>
      <circle class={slots.track()} cx="12" cy="12" r="9" stroke-width="3" />
      {#if variant === "orbit"}
        <circle class={slots.head()} cx="12" cy="3" r="3" />
      {:else}
        <path
          class={slots.head()}
          d="M21 12a9 9 0 0 0-9-9"
          stroke-width="3"
          stroke-linecap="round"
        />
      {/if}
    </svg>
  {/if}
  <span class={slots.label()}>{label}</span>
</div>
