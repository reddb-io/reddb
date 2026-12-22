<script lang="ts">
  import { MediaQuery } from 'svelte/reactivity'
  import { Stack } from '@reddb-io/design-system/base'
  import { NavItem, SidebarNavigation, SidebarPanel, SidebarRail, type ApplicationNavigationItem } from '@reddb-io/design-system/app'
  import { readerDensity } from './docs-ui'

  type Navigation = { items: (ApplicationNavigationItem & { compactLabel?: string })[]; currentId: string; label: string }
  let { sections, menu }: { sections: Navigation; menu?: Navigation } = $props()
  const railItems = $derived($readerDensity === 'compact'
    ? sections.items.map(item => ({ ...item, label: item.compactLabel ?? item.label }))
    : sections.items)
  const mobile = new MediaQuery('(max-width: 48rem)')
  function close() { document.dispatchEvent(new Event('reddb:toggle-contents')) }
  $effect(() => {
    if (menu && !mobile.current) document.dispatchEvent(new Event('reddb:sidebar-ready'))
  })
</script>

{#if !menu}
  <SidebarRail {...sections} items={railItems} showLabels/>
{:else}
  <SidebarPanel title={menu.label} titleHidden resizable={!mobile.current} ondismiss={mobile.current ? close : undefined} class="h-full">
    <Stack gap="layout-md">
      {#if mobile.current}
        <div class="section-picker grid grid-cols-2">
          {#each sections.items as item (item.id)}
            <NavItem label={item.label} href={item.href} current={item.id === sections.currentId}/>
          {/each}
        </div>
      {/if}
      <SidebarNavigation {...menu}/>
    </Stack>
  </SidebarPanel>
{/if}
