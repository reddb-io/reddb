<script lang="ts">
  import { MediaQuery } from 'svelte/reactivity'
  import SlidersHorizontal from '@lucide/svelte/icons/sliders-horizontal'
  import { Icon, Popover, Stack, ToggleGroup } from '@reddb-io/design-system/base'

  let { portuguese = false, target = document.documentElement, theme = $bindable('light'),
    density = $bindable('comfortable'), onchange, onchoice }: {
    portuguese?: boolean
    target?: HTMLElement
    theme?: string
    density?: string
    onchange?: (scheme: string, density: string) => void
    onchoice?: (key: 'theme' | 'density', value: string) => void
  } = $props()
  const label = $derived(portuguese ? 'Preferências rápidas' : 'Quick preferences')
  const prefersDark = new MediaQuery('(prefers-color-scheme: dark)')
  $effect(() => {
    const scheme = theme === 'system' ? (prefersDark.current ? 'dark' : 'light') : theme
    target.dataset.colorScheme = scheme
    target.dataset.density = density
    onchange?.(scheme, density)
  })
</script>

<Popover triggerLabel={label} contentLabel={label} variant="ghost" size="sm" align="end"
  triggerClass="rounded-full aspect-square px-0" class="w-[17rem] max-h-[var(--bits-floating-available-height)] overflow-y-auto">
  {#snippet trigger()}<Icon icon={SlidersHorizontal} size="sm" />{/snippet}
  <Stack gap="layout-sm" class="[&_legend]:mb-[var(--reddb-spatial-gap-sm)] [&_legend]:text-caption [&_legend]:text-ink-muted">
    <ToggleGroup legend={portuguese ? 'Tema' : 'Theme'} size="sm" listClass="w-full" optionClass="flex-1" bind:value={theme}
      onvaluechange={value => onchoice?.('theme', value)}
      options={[
        { value: 'system', label: portuguese ? 'Sistema' : 'System' },
        { value: 'light', label: portuguese ? 'Claro' : 'Light' },
        { value: 'dark', label: portuguese ? 'Escuro' : 'Dark' },
      ]} />
    <ToggleGroup legend={portuguese ? 'Densidade' : 'Density'} size="sm" overflow="wrap" listClass="grid w-full grid-cols-2" bind:value={density}
      onvaluechange={value => onchoice?.('density', value)}
      options={[
        { value: 'tiny', label: portuguese ? 'Mínima' : 'Tiny' },
        { value: 'compact', label: portuguese ? 'Compacta' : 'Compact' },
        { value: 'comfortable', label: portuguese ? 'Confortável' : 'Comfortable' },
        { value: 'spacious', label: portuguese ? 'Espaçosa' : 'Spacious' },
      ]} />
  </Stack>
</Popover>
