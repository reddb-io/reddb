<script lang="ts">
  import { Card, Carousel, Heading, Link, Stack, Text } from '@reddb-io/design-system/base'
  import {
    ChartNoAxesCombined, FileJson, GitFork, KeyRound, ListOrdered, ScrollText, Table2, Waypoints,
  } from '@lucide/svelte'

  const slides = [
    { label: 'Table', icon: Table2, href: 'tables/', question: 'Which invoices are overdue?',
      sample: 'due_date  ·  amount  ·  paid', detail: 'Filter by due date and payment status, then sum the outstanding amounts by customer.' },
    { label: 'Document', icon: FileJson, href: 'documents/', question: 'What came in with this webhook?',
      sample: 'payload  →  customer  →  email', detail: 'Keep the nested payload intact. Read a single field even if each provider sends a different shape.' },
    { label: 'Key–value', icon: KeyRound, href: 'key-value/', question: 'Where should this short link go?',
      sample: 'start  →  /guide/getting-started/', detail: 'Look up a destination by its exact alias. Change one value when the destination moves.' },
    { label: 'Graph', icon: GitFork, href: 'graphs/', question: 'What breaks if this service fails?',
      sample: 'checkout  →  billing  →  identity', detail: 'Follow incoming dependencies from identity to find direct callers and the services that depend on them.' },
    { label: 'Vector', icon: Waypoints, href: 'vectors/', question: 'Which articles explain the same idea?',
      sample: 'forgot password  →  account recovery', detail: 'Rank article embeddings by similarity to the query, even when the wording differs.' },
    { label: 'Time series', icon: ChartNoAxesCombined, href: 'time-series/', question: 'When did the temperature rise?',
      sample: '09:00  18 °C  →  12:00  24 °C', detail: 'Keep successive readings for each sensor. Compare intervals without losing the earlier values.' },
    { label: 'Stream', icon: ScrollText, href: 'streams/', question: 'What happened during this request?',
      sample: 'accepted  →  retried  →  timed out', detail: 'Append one event per step. Filter the retained log by trace ID to reconstruct the request.' },
    { label: 'Queue', icon: ListOrdered, href: '../queues/', question: 'Who sends the receipt?',
      sample: 'job  →  worker  →  acknowledgement', detail: 'Let one worker claim the job. Acknowledge it after the mail service accepts the receipt.' },
  ]
</script>

<Carousel label="Choose a collection model" {slides}>
  {#snippet viewport({ active })}
    {@const slide = slides[active]}
    <div role="group" aria-roledescription="slide" aria-label={active + 1 + ' of ' + slides.length + ' — ' + slide.label}>
      <Card>
        <Stack gap="layout-sm">
          <Stack direction="row" gap="md" align="center">
            {#key slide.icon}
              <slide.icon aria-hidden="true" size={40} strokeWidth={1.6} class="shrink-0 text-primary" />
            {/key}
            <Stack gap="sm">
              <Text role="caption">{slide.label}</Text>
              <Heading level={3}>{slide.question}</Heading>
            </Stack>
          </Stack>
          <Text>{slide.detail}</Text>
          <div class="rounded-md bg-elevation-sunken-surface p-[var(--reddb-spatial-inset-md)] font-mono text-caption">{slide.sample}</div>
          <Link href={slide.href}>Explore {slide.label}</Link>
        </Stack>
      </Card>
    </div>
  {/snippet}
</Carousel>
