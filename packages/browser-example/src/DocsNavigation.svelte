<script lang="ts">
  import { BookOpen, Database, Home, Network } from '@lucide/svelte'
  import SidebarNavigation from '../vendor/docs-ds/kits/app/dist/src/composites/SidebarNavigation.svelte'
  import SidebarRail from '../vendor/docs-ds/kits/app/dist/src/composites/SidebarRail.svelte'
  import BottomNavigation from '../vendor/docs-ds/kits/app/dist/src/composites/BottomNavigation.svelte'
  import NavItem from '../vendor/docs-ds/kits/app/dist/src/primitives/NavItem.svelte'
  type Link = { id: string; href: string; label: string }
  let { links, currentId, label, rail = false }: { links: Link[]; currentId: string; label: string; rail?: boolean } = $props()
  const icons: Record<string, typeof Home> = { Overview: Home, Guide: BookOpen, Types: Database, Algorithms: Network }
  const items = $derived(links.map(link => ({ ...link, icon: rail ? icons[link.label] : undefined })))
</script>
{#if rail}
  <div class="docs-rail"><SidebarRail {items} {currentId} {label} showLabels railWidth={75} itemSize={30} iconSize={18} itemGap={4} labelGap={0} railPadding={2} labelSize={11}/></div>
  <div class="docs-dock"><BottomNavigation {items} {currentId} {label}/></div>
{:else}
  <h3 class="group-title">{label}</h3>
  {#if currentId}<SidebarNavigation {label} {items} {currentId}/>
  {:else}<nav aria-label={label}>{#each items as item (item.id)}<NavItem label={item.label} href={item.href}/>{/each}</nav>{/if}
{/if}
