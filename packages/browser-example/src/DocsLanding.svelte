<script lang="ts">
  import type { ComponentProps } from 'svelte'
  import { Heading, Prose, Stack } from '@reddb-io/design-system/base'
  import DocsGuideCards from './DocsGuideCards.svelte'
  import { Hero, HeroCta } from '@reddb-io/design-system/marketing'

  let { getStarted, signup, items }: {
    getStarted: string
    signup: string
    items: ComponentProps<typeof DocsGuideCards>['items']
  } = $props()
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

<section class="landing-intro" data-theme="article" aria-labelledby="about-title">
  <Heading level={2} role="title" id="about-title">What is RedDB?</Heading>
  <Prose>
    <p data-lead>RedDB is a multi-model database. A single database can hold a table of products, a graph of their relationships and a vector index for similarity search.</p>
    <p>Each named collection has a model that determines how you store and query its data. Use SQL to filter rows, graph operations to follow edges, or a nearest-neighbor query to find related items. The reference documents those operations, and the lab lets you run them in your browser.</p>
  </Prose>
</section>
<section class="landing-guides" data-theme="article" aria-labelledby="explore-title">
  <Stack gap="layout-lg">
    <Heading level={2} role="title" id="explore-title">Explore the docs</Heading>
    <DocsGuideCards {items}/>
  </Stack>
</section>
