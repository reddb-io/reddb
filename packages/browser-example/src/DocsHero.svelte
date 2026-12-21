<script lang="ts">
  import { Hero, HeroCta } from '@reddb-io/design-system/marketing'

  let { getStarted, signup }: { getStarted: string; signup: string } = $props()
</script>

<Hero data-theme="marketing" class="landing-hero" scale="headline" mediaSpan="balanced" mediaFrame="rounded"
  image={{ src: './graph-threads.webp', alt: '', decorative: true, width: 960, height: 640 }} priority
  eyebrow="RedDB documentation" title="One database for rows, graphs and vectors."
  description="Query structured records, traverse relationships and search embeddings in the same database. Try RedDB in your browser or connect to your own instance.">
  {#snippet actions()}
    <HeroCta href={getStarted} variant="primary">Get started <span aria-hidden="true">→</span></HeroCta>
    <HeroCta href={signup} variant="secondary" data-signup="hero">Get a free database</HeroCta>
  {/snippet}
</Hero>
