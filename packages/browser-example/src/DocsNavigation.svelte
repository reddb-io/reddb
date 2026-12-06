<script lang="ts">
  import type { ApplicationNavigationItem } from '../vendor/docs-ds/kits/app/dist/src/composites/navigation.behavior'
  import SidebarNavigation from '../vendor/docs-ds/kits/app/dist/src/composites/SidebarNavigation.svelte'
  import SidebarRail from '../vendor/docs-ds/kits/app/dist/src/composites/SidebarRail.svelte'
  import NavItem from '../vendor/docs-ds/kits/app/dist/src/primitives/NavItem.svelte'
  let { items, currentId, label, rail = false }: { items: ApplicationNavigationItem[]; currentId: string; label: string; rail?: boolean } = $props()
</script>
{#if rail}
  <SidebarRail {items} {currentId} {label} showLabels railWidth={75} itemSize={30} iconSize={18} itemGap={4} labelGap={0} railPadding={2} labelSize={11}/>
{:else}
  <h3 class="group-title">{label}</h3>
  {#if currentId}<SidebarNavigation {label} {items} {currentId}/>
  {:else}<nav aria-label={label}>{#each items as item (item.id)}<NavItem label={item.label} href={item.href}/>{/each}</nav>{/if}
{/if}
