<script lang="ts">
  import { MediaQuery } from 'svelte/reactivity'
  import { Heading, Stack } from '@reddb-io/design-system/base'
  import { NavItem, SidebarNavigation, SidebarPanel, SidebarRail, type ApplicationNavigationItem } from '@reddb-io/design-system/app'

  type Group = { items: ApplicationNavigationItem[]; currentId: string; label: string }
  let { sections, groups }: { sections: Group; groups?: Group[] } = $props()
  const mobile = new MediaQuery('(max-width: 48rem)')
  function close() { document.dispatchEvent(new Event('reddb:toggle-contents')) }
  $effect(() => {
    if (groups && !mobile.current) document.dispatchEvent(new Event('reddb:sidebar-ready'))
  })
</script>

{#if !groups}
  <SidebarRail {...sections} showLabels/>
{:else}
  <SidebarPanel title="Contents" resizable={!mobile.current} ondismiss={mobile.current ? close : undefined} class="h-full">
    <Stack gap="layout-md">
      {#if mobile.current}
        <div class="section-picker grid grid-cols-2">
          {#each sections.items as item (item.id)}
            <NavItem label={item.label} href={item.href} current={item.id === sections.currentId}/>
          {/each}
        </div>
      {/if}
      {#each groups as group}
        <Stack gap="sm">
          <Heading level={3}>{group.label}</Heading>
          {#if group.currentId}<SidebarNavigation {...group}/>
          {:else}
            <nav aria-label={group.label}>
              {#each group.items as item (item.id)}<NavItem label={item.label} href={item.href}/>{/each}
            </nav>
          {/if}
        </Stack>
      {/each}
    </Stack>
  </SidebarPanel>
{/if}
