<script lang="ts">
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import type { Result, NativeType } from './docs-graph'
  import type { GeoMapGeography } from '../../../vendor/ds/kits/data/src/geo-map'
  let { result, inspect }: { result?: Result; inspect: (type: NativeType, key: string | number) => void } = $props()
  export function show(value?: Result) { result = value }
  const euros = new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'EUR' })
  function chartSelection(node: HTMLElement) {
    function activate(event: MouseEvent | KeyboardEvent) {
      if (event instanceof KeyboardEvent && event.key !== 'Enter' && event.key !== ' ') return
      const slider = event.target instanceof Element && event.target.closest('[role="slider"]')
      if (!slider) return
      const point = result?.series?.[0].data[Number(slider.getAttribute('aria-valuenow'))]
      if (point?.timestamp) { event.preventDefault(); inspect('TIMESERIES', point.timestamp) }
    }
    node.addEventListener('click', activate)
    node.addEventListener('keydown', activate)
    return { destroy() { node.removeEventListener('click', activate); node.removeEventListener('keydown', activate) } }
  }
</script>
{#if result?.series?.[0].data.length}
  <section class="visualization" aria-label="Fare history chart" use:chartSelection>
    {#await import('../../../vendor/ds/kits/data/src/TimeSeries.svelte') then chart}
      <chart.default label="Rio–London quotes and forecast in euros" data={result.series} curve="linear" height={170}
        format={n => euros.format(n)} formatX={n => new Date(n).toISOString().slice(5, 10)} />
    {/await}
    <div class="tools-row native-quotes" aria-label="Daily quotes">
      {#each result.series[0].data as quote}
        <Button variant="secondary" size="sm" onclick={() => quote.timestamp && inspect('TIMESERIES', quote.timestamp)}>{new Date(quote.x).toISOString().slice(5, 10)} · {euros.format(quote.y)}</Button>
      {/each}
    </div>
  </section>
{:else if result?.points?.length}
  <section class="visualization" aria-label="Airport map">
    {#await Promise.all([import('../../../vendor/ds/kits/data/src/GeoMap.svelte'), import('./airport-land.json')]) then modules}
      {@const Map = modules[0].default}
      <Map label="Airport locations" points={result.points} geography={modules[1].default as GeoMapGeography}
        attribution="Airports: OurAirports · Land: Natural Earth" onselectedchange={code => inspect('GEOPOINT', code)} />
    {/await}
  </section>
{:else if result}
  <p role="status">No matching records in this database.</p>
{/if}
