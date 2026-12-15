<script module lang="ts">
  export type { VisualizationSize, VisualizationSeries } from "./visualization";
  export type { RadarAxis, RadarSeries } from "./radar";
</script>
<script lang="ts">
  import type { RadarContract } from "./core/contracts/radar";
  import Frame from "./internal/VisualizationFrame.svelte";
  import Mark from "./internal/VisualizationMark.svelte";
  import { edge, ink, mutedInk, surface, seriesColor, tint, number, short, type VisualizationSize } from "./visualization";
  import Canvas from "./internal/ChartCanvas.svelte";
  import { radarData, radarPoint, radarFraction, type RadarAxis, type RadarSeries } from "./radar";
  interface Props extends RadarContract {
    /** Reports selection for application-owned filtering or detail navigation. */
    onselectedchange?: (id: string) => void;
    /** Extra classes on the outer figure. */
    class?: string;
  }
  let { axes, data, label = "Radar", description, width, height, size = "lg", selected = $bindable(""), onselectedchange, interactive = true, detailHref, class: className = "" }: Props = $props();
  let hoveredSeries = $state<string | null>(null);
  function select(id: string) { selected = id; onselectedchange?.(id); }
  const series = $derived(radarData(axes,data));
  const rows = $derived(series.map(s=>({...s,value:axes.map(a=>`${a.label}: ${s.values[a.id]??"unavailable"}`).join(" · ")})));
</script>
<Frame kind="Radar" {label} {description} {width} {height} widthUnits={5} {size} {selected} {detailHref} rows={rows} legend={series} onselect={interactive ? select : undefined} class={className} >
  {#snippet children({ width: w, height: h })}
    {@const cx=w/2} {@const cy=h/2} {@const hPad = w < 360 ? 58 : 78} {@const radius=Math.max(24,Math.min(w/2-hPad,h/2-34))}
    <Canvas width={w} height={h} {label}>
      {#each [0.25,0.5,0.75,1] as fraction}
        <polygon points={axes.map((_,i)=>{const p=radarPoint(i,axes.length,fraction,cx,cy,radius);return `${p.x},${p.y}`;}).join(" ")} fill="none" stroke={edge} stroke-opacity={fraction === 1 ? 0.9 : 0.55}/>
        <text x={cx + 4} y={cy - radius * fraction + 3} fill={mutedInk} class="pointer-events-none font-code text-caption numeric">{Math.round(fraction * 100)}</text>
      {/each}
      {#each axes as axis,i}
        {@const p=radarPoint(i,axes.length,1,cx,cy,radius)} {@const l=radarPoint(i,axes.length,w < 360 ? 1.12 : 1.14,cx,cy,radius)}
        <line x1={cx} y1={cy} x2={p.x} y2={p.y} stroke={edge} stroke-opacity="0.65"/>
        <text x={l.x} y={l.y} text-anchor={Math.abs(l.x-cx)<1?"middle":l.x>cx?"start":"end"} dominant-baseline="middle" fill={mutedInk} class="text-caption">{short(axis.label, w < 360 ? 12 : 22)}</text>
      {/each}
      {#each series as s (s.id)}
        {@const complete=axes.every(a=>s.values[a.id]!=null)}
        {@const path=axes.map((a,i)=>{const v=s.values[a.id];if(v==null)return "";const p=radarPoint(i,axes.length,radarFraction(v,a),cx,cy,radius);return `${i===0||s.values[axes[i-1]!.id]==null?"M":"L"}${p.x},${p.y}`;}).join(" ")+(complete?" Z":"")}
        {@const activeId = hoveredSeries ?? (selected || null)}
        {@const isFocused = activeId === s.id}
        {@const isDimmed = activeId !== null && !isFocused}
        <Mark id={s.id} label={rows.find(r=>r.id===s.id)!.value} {selected} onselect={interactive?select:undefined}>
          <!-- svelte-ignore a11y_no_static_element_interactions -->
          <g
            style:opacity={isDimmed ? 0.26 : 1}
            class="transition-opacity duration-[var(--reddb-motion-press-duration)]"
            onpointerenter={() => (hoveredSeries = s.id)}
            onpointerleave={() => { if (hoveredSeries === s.id) hoveredSeries = null; }}
          >
            <path d={path} fill={complete?tint(seriesColor(s.series, s.color),14):"none"} fill-opacity={complete?(isFocused ? 0.68 : 0.45):0} stroke={seriesColor(s.series, s.color)} stroke-width={isFocused?2.75:1.75}/>
            {#each axes as a,i}{#if s.values[a.id]!=null}{@const p=radarPoint(i,axes.length,radarFraction(s.values[a.id]!,a),cx,cy,radius)}<circle cx={p.x} cy={p.y} r={isFocused ? 4 : 3} fill={seriesColor(s.series, s.color)} stroke="var(--reddb-color-background)" stroke-width="1"/>{/if}{/each}
          </g>
        </Mark>
      {/each}
    </Canvas>
  {/snippet}
</Frame>
