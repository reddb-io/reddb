<!--
  Floating translucent hover tooltip shared by all Data Kit charts (ADR 0065).
  Uses token-backed frosted overlay surface (`bg-elevation-overlay-surface/85 backdrop-blur-md`)
  and auto-flips at container edges so it never clips or blocks pointer events.
-->
<script lang="ts">
  import { chartHoverTooltipClasses as styles } from "../chart-tooltip.variants";
  import { computeTooltipPlacement, type ChartTooltipPayload } from "../core/chart-tooltip";

  interface Props {
    payload: ChartTooltipPayload | null;
  }

  const { payload }: Props = $props();

  const placement = $derived(
    payload
      ? computeTooltipPlacement(
          payload.x,
          payload.y,
          payload.containerWidth,
          payload.containerHeight,
        )
      : null,
  );
</script>

{#if payload && placement && (payload.title || payload.items.length > 0)}
  <div
    data-chart-hover-tooltip
    aria-hidden="true"
    class={styles.root}
    style:left={`${placement.left}px`}
    style:top={`${placement.top}px`}
    style:transform={`translate(${placement.flipX ? "-100%" : "0"}, ${placement.flipY ? "-100%" : "0"})`}
  >
    {#if payload.title || payload.subtitle}
      <div class={styles.header}>
        {#if payload.title}<span class={styles.title}>{payload.title}</span>{/if}
        {#if payload.subtitle}<span class={styles.subtitle}>{payload.subtitle}</span>{/if}
      </div>
    {/if}
    {#if payload.items.length > 0}
      <ul class={styles.list}>
        {#each payload.items as item, idx (item.id ?? idx)}
          <li class={styles.row}>
            <span class={styles.labelGroup}>
              {#if item.color}
                <span class={styles.swatch} style:background={item.color}></span>
              {/if}
              <span class={styles.label}>{item.label}</span>
            </span>
            {#if item.value || item.detail}
              <span class={styles.valueGroup}>
                {#if item.value}<strong class={styles.value}>{item.value}</strong>{/if}
                {#if item.detail}<span class={styles.detail}>{item.detail}</span>{/if}
              </span>
            {/if}
          </li>
        {/each}
      </ul>
    {/if}
  </div>
{/if}
