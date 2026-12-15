<script lang="ts">
  import { Card, Carousel, Heading, Link, Stack, Text } from '@reddb-io/design-system/base'
  import {
    Activity, Boxes, ChartNoAxesCombined, DatabaseZap, FileJson, Fingerprint, GitFork,
    KeyRound, Layers, ListOrdered, Settings2, Table2, Timer, Vault, Waypoints,
  } from '@lucide/svelte'

  const slides = [
    { label: 'Table', icon: Table2, section: 'records', question: 'Which airports serve London?',
      sample: 'LHR  ·  Heathrow  ·  London', detail: 'Give every airport the same columns. Filter by city and return only the codes and names you need.' },
    { label: 'Document', icon: FileJson, section: 'records', question: 'Where should I meet my driver?',
      sample: 'LIS  →  arrival.meeting_point  →  Blue desk', detail: 'Keep each guide together. One airport can add a shuttle schedule while another gives walking directions.' },
    { label: 'Key–value', icon: KeyRound, section: 'keys', question: 'What does this country code mean?',
      sample: 'PT  →  Portugal', detail: 'Read a name by its exact key. Store the translation once and reuse the code across airport records.' },
    { label: 'Graph', icon: GitFork, section: 'graph', question: 'Can I reach Rome through Madrid?',
      sample: 'LIS  →  MAD  →  FCO', detail: 'Follow directed legs between airports. A new connection can unlock many itineraries without storing each complete trip.' },
    { label: 'Vector', icon: Waypoints, section: 'vectors', question: 'Which guides describe similar arrivals?',
      sample: '[1, 0]  →  [0.8, 0.2]  ·  Lisbon arrivals', detail: 'Rank embeddings by distance. Similar guides can surface even when the traveler uses different words.' },
    { label: 'Time series', icon: ChartNoAxesCombined, section: 'time', question: 'Did the fare go up?',
      sample: '09:00  €160  →  12:00  €184', detail: 'Append a timestamped observation for each quote. Compare a route over time without losing the earlier price.' },
    { label: 'Hypertable', icon: Layers, section: 'time', question: 'Which flights landed yesterday?',
      sample: 'Monday  ·  Tuesday  ·  Wednesday', detail: 'Split a table into time chunks. A query for one day can skip chunks outside that window.' },
    { label: 'Metrics', icon: Activity, section: 'time', question: 'How busy is the search service?',
      sample: 'Route searches  ·  128 per minute', detail: 'Track operational measurements by service. A dashboard can read counts without replaying every search request.' },
    { label: 'Queue', icon: ListOrdered, section: 'delivery', question: 'Who refreshes the quote?',
      sample: 'LIS–FCO  →  worker  →  acknowledgement', detail: 'Hand work to a consumer and acknowledge completion. The traveler can keep browsing while the job runs.' },
    { label: 'HyperLogLog', icon: Boxes, section: 'estimates', question: 'How many distinct travelers visited?',
      sample: 'Ada  ·  Ada  ·  Lin  →  about 2 visitors', detail: 'Estimate cardinality with a sketch. It saves space when keeping a set of every distinct ID would be costly.' },
    { label: 'Count-Min Sketch', icon: Timer, section: 'estimates', question: 'How often is this route searched?',
      sample: 'LIS–FCO  ·  estimated searches', detail: 'Share counters across routes to limit memory. Collisions can inflate the estimate, so keep exact counts for billing.' },
    { label: 'Cuckoo filter', icon: Fingerprint, section: 'estimates', question: 'Have we seen this booking code?',
      sample: 'AB12  →  possible match  →  check booking', detail: 'Store compact fingerprints to test membership. Confirm positive results against the booking record.' },
    { label: 'Config', icon: Settings2, section: 'keys', question: 'Which currency should the planner use?',
      sample: 'currency  →  EUR', detail: 'Read a named setting shared by the application. Change the default once without updating individual routes.' },
    { label: 'Vault', icon: Vault, section: 'keys', question: 'Where does the provider token belong?',
      sample: 'planner_secrets  ·  provider_token', detail: 'Keep credentials behind the server vault’s access controls. A route record only needs the name of the credential.' },
    { label: 'Blob Cache', icon: DatabaseZap, section: 'cache', question: 'Can the next request reuse this response?',
      sample: 'GIG–LHR  ·  cached for 30 seconds', detail: 'Serve saved bytes until they expire. Repeated reads can skip the fare query while the history stays in the time series.' },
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
          <Link href={'#' + slide.section}>Explore {slide.label}</Link>
        </Stack>
      </Card>
    </div>
  {/snippet}
</Carousel>
