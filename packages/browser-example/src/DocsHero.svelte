<script lang="ts">
  import Hero from '../vendor/docs-ds/kits/marketing/dist/src/composites/Hero.svelte'
  import HeroCta from '../vendor/docs-ds/kits/marketing/dist/src/composites/HeroCta.svelte'

  let { getStarted, signup }: { getStarted: string; signup: string } = $props()
</script>

<Hero data-theme="marketing" data-color-scheme="light" class="landing-hero" scale="headline" mediaSpan="balanced" mediaFrame="flush"
  eyebrow="RedDB documentation" title="One database for rows, graphs and vectors."
  description="Query structured records, traverse relationships and search embeddings in the same database. Try RedDB in your browser or connect to your own instance.">
  {#snippet titleContent()}One database for <em>rows, graphs and vectors.</em>{/snippet}
  {#snippet actions()}
    <HeroCta href={getStarted} variant="primary">Get started <span aria-hidden="true">→</span></HeroCta>
    <HeroCta href={signup} variant="secondary" data-signup="hero">Get a free database</HeroCta>
  {/snippet}
  {#snippet media()}
    <img src="./graph-threads.webp" alt="" width="960" height="640" fetchpriority="high" />
  {/snippet}
</Hero>
