<script lang="ts">
  import type { SVGAttributes } from "svelte/elements";
  import { BUILTIN_GLYPHS } from "../core/builtin-glyphs";
  import { iconColor, iconDimension, type BuiltinIconName, type IconColor, type IconSize } from "../core/icon";

  interface Props extends Omit<SVGAttributes<SVGSVGElement>, "color" | "height" | "stroke" | "stroke-width" | "width"> {
    icon: BuiltinIconName;
    size: IconSize;
    color?: IconColor;
  }
  let { icon, size, color = "current", ...rest }: Props = $props();
  const dimension = $derived(iconDimension(size));
</script>

<svg {...rest} data-icon width={dimension} height={dimension} viewBox="0 0 24 24" fill="none" stroke={iconColor(color)} stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  {#each BUILTIN_GLYPHS[icon] as node}
    {#if "d" in node}<path {...node} />
    {:else if "r" in node}<circle {...node} />
    {:else}<rect {...node} />{/if}
  {/each}
</svg>
