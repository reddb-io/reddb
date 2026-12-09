<script lang="ts">
  import { onMount } from 'svelte';
  import { Button } from '@reddb-io/design-system/base';
  import { Banner } from '@reddb-io/design-system/marketing';
  import { getConsent, setConsent } from './index.ts';
  let { description, advertising, essentialOnly = false, onEssential }: {
    description: string; advertising: boolean; essentialOnly?: boolean; onEssential?: () => void;
  } = $props();
  let open = $state(false);

  onMount(() => {
    open = getConsent().is_default;
    const reopen = () => (open = true);
    window.addEventListener('rdb:consent-open', reopen);
    return () => window.removeEventListener('rdb:consent-open', reopen);
  });

  function choose(all: boolean) {
    const v = all && !essentialOnly ? 'granted' : 'denied';
    const ad = advertising ? v : 'denied';
    setConsent({ analytics_storage: v, ad_storage: ad, ad_user_data: ad, ad_personalization: ad });
    if (v === 'denied') onEssential?.();
    open = false;
  }
</script>

{#if open}
  <div data-consent-banner class="fixed inset-x-4 bottom-4 z-50 sm:bottom-6 sm:left-6 sm:right-auto sm:w-full sm:max-w-md">
    <Banner title="Cookies" class="shadow-elevation-raised" aria-describedby="consent-body">
      <p id="consent-body" class="m-0">
        {description}
      </p>
      {#snippet actions()}
        <Button size="sm" disabled={essentialOnly} onclick={() => choose(true)} data-track="consent_choice" data-track-label="accept">Accept all</Button>
        <Button size="sm" variant="secondary" onclick={() => choose(false)}>Essential only</Button>
      {/snippet}
    </Banner>
  </div>
{/if}
