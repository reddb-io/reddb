<script lang="ts">
  import { onMount } from 'svelte'
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import Banner from '../vendor/docs-ds/kits/marketing/dist/src/composites/Banner.svelte'

  // The landing site's Banner, actions and reopen event, with the docs measurement policy.
  type Consent = { decided: boolean; privacyControl: boolean; choose: (accept: boolean) => void }
  let consent = $state<Consent>()
  let open = $state(false)
  onMount(() => {
    const settings = document.querySelector<HTMLButtonElement>('[data-cookie-settings]')!
    const ready = () => {
      consent = (window as Window & { docsConsent?: Consent }).docsConsent
      if (consent) { settings.hidden = false; open = !consent.decided }
    }
    const reopen = () => { open = true }
    const settingsClick = () => window.dispatchEvent(new Event('rdb:consent-open'))
    ready()
    window.addEventListener('rdb:consent-ready', ready)
    window.addEventListener('rdb:consent-open', reopen)
    settings.addEventListener('click', settingsClick)
    return () => {
      settings.removeEventListener('click', settingsClick)
      window.removeEventListener('rdb:consent-ready', ready)
      window.removeEventListener('rdb:consent-open', reopen)
    }
  })
  function choose(accept: boolean) {
    consent?.choose(accept)
    open = false
  }
</script>
{#if open && consent}
  <div class="consent-banner">
    <Banner title="Cookies" aria-describedby="consent-body">
      <p id="consent-body">{consent.privacyControl ? 'Your browser has requested essential cookies only.' : 'Allow Google Analytics to measure documentation visits and clicks on sign-up links? You can change your choice in Cookie settings.'}</p>
      {#snippet actions()}
        <Button size="sm" disabled={consent?.privacyControl} onclick={() => choose(true)}>Accept all</Button>
        <Button size="sm" variant="secondary" onclick={() => choose(false)}>Essential only</Button>
      {/snippet}
    </Banner>
  </div>
{/if}
