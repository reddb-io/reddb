<!-- Semantic positive-feedback and milestone celebration wrapper. -->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { CelebrationContract } from "./core/contracts/celebration";
  import { celebrationMotion, computeSparks, MOTION_LEVELS, type MotionLevel } from "./core/celebration";
  import { celebration } from "./celebration.variants";
  import { useReducedMotion } from "./reduced-motion.svelte";

  interface Props extends CelebrationContract {
    /** Wrapped trigger, badge, or milestone surface. */
    children?: Snippet;
    /** Extra classes merged onto the root wrapper. */
    class?: string;
  }

  let {
    intensity = "spark",
    tone = "success",
    active = false,
    triggerKey = 0,
    motion,
    triggerOnClick = false,
    children,
    class: className,
  }: Props = $props();

  const reduced = useReducedMotion();
  let rootEl = $state<HTMLSpanElement>();
  let clickBurst = $state(0);
  let sampledMotion = $state<MotionLevel | undefined>(undefined);

  /** The level's spark budget where the burst fires (`--reddb-motion-celebration-particles`); the level's default when unstyled. */
  function readBudget(): number | undefined {
    if (!rootEl || typeof getComputedStyle !== "function") return undefined;
    const budget = Number.parseFloat(getComputedStyle(rootEl).getPropertyValue("--reddb-motion-celebration-particles"));
    return Number.isFinite(budget) ? budget : undefined;
  }

  function readNearestMotion(): MotionLevel | undefined {
    const raw = rootEl?.closest("[data-motion]")?.getAttribute("data-motion");
    return raw && (MOTION_LEVELS as readonly string[]).includes(raw) ? (raw as MotionLevel) : undefined;
  }

  const explicitMotion = $derived(motion ?? sampledMotion);
  const effectiveMotion = $derived<MotionLevel>(
    celebrationMotion(explicitMotion, reduced.current),
  );
  const firing = $derived((active || clickBurst > 0) && effectiveMotion !== "calm");
  const burstKey = $derived(`${String(triggerKey)}:${clickBurst}`);
  const particles = $derived(
    firing
      ? computeSparks({
          intensity,
          motion: effectiveMotion,
          budget: readBudget(),
          seed: typeof triggerKey === "number" ? triggerKey + clickBurst + 1 : clickBurst + 1,
        })
      : [],
  );
  const styles = $derived(celebration({ tone }));

  function handleClick(): void {
    if (!triggerOnClick) return;
    sampledMotion = readNearestMotion();
    clickBurst += 1;
  }

  $effect(() => {
    if (active) sampledMotion = readNearestMotion();
  });
</script>

<!-- svelte-ignore a11y_no_static_element_interactions -->
<!-- svelte-ignore a11y_click_events_have_key_events -->
<span
  bind:this={rootEl}
  data-celebration
  data-celebration-intensity={intensity}
  data-motion={motion}
  class={styles.root({ class: className })}
  onclick={handleClick}
>
  {@render children?.()}
  {#if firing}
    {#key burstKey}
      <span aria-hidden="true" data-celebration-overlay class={styles.overlay()}>
        <span
          data-celebration-ring
          class={styles.ring()}
          style="animation:reddb-pulse-ring 520ms var(--reddb-easing-emphasized,cubic-bezier(0.2,0,0,1)) 1 forwards;"
        ></span>
        {#each particles as particle (particle.id)}
          <span
            data-celebration-spark
            class={celebration({ sparkColor: particle.color }).spark()}
            style={`width:${particle.size}px;height:${particle.size}px;--reddb-spark-tx:${particle.dx}px;--reddb-spark-ty:${particle.dy}px;animation:reddb-spark-fly ${particle.durationMs}ms var(--reddb-easing-emphasized,cubic-bezier(0.2,0,0,1)) ${particle.delayMs}ms 1 forwards;`}
          ></span>
        {/each}
      </span>
    {/key}
  {/if}
</span>
