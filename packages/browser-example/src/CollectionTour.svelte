<script lang="ts">
  import { Card, Carousel, Heading, Link, Stack, Text } from '@reddb-io/design-system/base'
  import {
    Activity, Boxes, ChartNoAxesCombined, DatabaseZap, FileJson, Fingerprint, GitFork,
    KeyRound, Layers, ListOrdered, ScrollText, Settings2, Table2, Timer, Vault, Waypoints,
  } from '@lucide/svelte'

  const slides = [
    { label: 'Table', icon: Table2, section: 'records', question: 'Which invoices are overdue?',
      sample: 'due_date  ·  amount  ·  paid', detail: 'Filter by due date and payment status, then sum the outstanding amounts by customer.' },
    { label: 'Document', icon: FileJson, section: 'documents', question: 'What came in with this webhook?',
      sample: 'payload  →  customer  →  email', detail: 'Keep the nested payload intact. Read a single field even if each provider sends a different shape.' },
    { label: 'Key–value', icon: KeyRound, section: 'keys', question: 'Where should this short link go?',
      sample: 'start  →  /guide/getting-started/', detail: 'Look up a destination by its exact alias. Change one value when the destination moves.' },
    { label: 'Graph', icon: GitFork, section: 'graph', question: 'What breaks if this service fails?',
      sample: 'checkout  →  billing  →  identity', detail: 'Follow incoming dependencies from identity to find direct callers and the services that depend on them.' },
    { label: 'Vector', icon: Waypoints, section: 'vectors', question: 'Which articles explain the same idea?',
      sample: 'forgot password  →  account recovery', detail: 'Rank article embeddings by similarity to the query, even when the wording differs.' },
    { label: 'Time series', icon: ChartNoAxesCombined, section: 'time', question: 'When did the temperature rise?',
      sample: '09:00  18 °C  →  12:00  24 °C', detail: 'Keep successive readings for each sensor. Compare intervals without losing the earlier values.' },
    { label: 'Stream', icon: ScrollText, section: 'streams', question: 'What happened during this request?',
      sample: 'accepted  →  retried  →  timed out', detail: 'Append one event per step. Filter the retained log by trace ID to reconstruct the request.' },
    { label: 'Queue', icon: ListOrdered, section: 'delivery', question: 'Who sends the receipt?',
      sample: 'job  →  worker  →  acknowledgement', detail: 'Let one worker claim the job. Acknowledge it after the mail service accepts the receipt.' },
    { label: 'Metrics', kind: 'Time series profile', icon: Activity, section: 'metrics', question: 'How busy is the API?',
      sample: 'http_requests_total  →  requests/s', detail: 'Use the metrics profile to track a request counter. Calculate the rate per service over a time window.' },
    { label: 'Hypertable', kind: 'Time partitioning', icon: Layers, section: 'chunks', question: 'Which hosts were slow last hour?',
      sample: 'host  ·  timestamp  ·  latency_ms', detail: 'Split timestamped rows into time chunks so a bounded query can skip older data.' },
    { label: 'Config', kind: 'Key–value profile', icon: Settings2, section: 'settings', question: 'How many retries should we allow?',
      sample: 'retry_limit  →  3', detail: 'Use the config profile to read the current policy by name without rewriting every job.' },
    { label: 'Vault', kind: 'Key–value profile', icon: Vault, section: 'settings', question: 'Where does the provider token belong?',
      sample: 'mail_secrets  ·  provider_token', detail: 'Keep credentials behind the vault’s access controls. Jobs can refer to the credential by name.' },
    { label: 'HyperLogLog', kind: 'Sketch', icon: Boxes, section: 'estimates', question: 'How many distinct visitors came today?',
      sample: 'Ada  ·  Ada  ·  Lin  →  about 2 visitors', detail: 'Estimate the number of distinct IDs with a compact sketch when keeping a full set would be costly.' },
    { label: 'Count-Min Sketch', kind: 'Sketch', icon: Timer, section: 'estimates', question: 'How often is this page requested?',
      sample: '/guide  →  estimated hits', detail: 'Share counters across pages to limit memory. Collisions can inflate the estimate, so keep exact counts for billing.' },
    { label: 'Cuckoo filter', kind: 'Membership test', icon: Fingerprint, section: 'estimates', question: 'Have we seen this event ID?',
      sample: 'evt-42  →  possible match  →  verify', detail: 'Test compact fingerprints first. Confirm a possible duplicate against the original record.' },
    { label: 'Blob Cache', kind: 'Cache service', icon: DatabaseZap, section: 'cache', question: 'Can the next request reuse this response?',
      sample: 'dashboard  ·  cached for 30 seconds', detail: 'Serve saved bytes until they expire. Regenerate the response from the source data on a miss.' },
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
              <Text role="caption">{slide.label} · {slide.kind ?? 'Collection model'}</Text>
              <Heading level={3}>{slide.question}</Heading>
            </Stack>
          </Stack>
          <Text>{slide.detail}</Text>
          <div class="rounded-md bg-elevation-sunken-surface p-[var(--reddb-spatial-inset-md)] font-mono text-caption">{slide.sample}</div>
          <Link href={'#' + slide.section}>Explore {slide.label}</Link>
        </Stack>
      </Card>
    </div>
  {/snippet}
</Carousel>
