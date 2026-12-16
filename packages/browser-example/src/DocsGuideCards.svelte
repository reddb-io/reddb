<script lang="ts">
  import { Card, GridList, Heading, Stack, Text } from '@reddb-io/design-system/base'

  let { items }: { items: { label: string; href: string; icon: string; description: string }[] } = $props()
</script>

<GridList columns={3} list={false} gap="lg">
  {#each items as item (item.href)}
    <a href={item.href} class="no-underline">
      <Card raised class="h-full">
        <Stack gap="md">
          <Stack direction="row" align="center" justify="between">
            <svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5"
              stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" class="text-primary"><path d={item.icon}/></svg>
            <span aria-hidden="true" class="text-ink-muted">→</span>
          </Stack>
          <Heading level={3}>{item.label}</Heading>
          <Text ink="muted">{item.description}</Text>
        </Stack>
      </Card>
    </a>
  {/each}
</GridList>
