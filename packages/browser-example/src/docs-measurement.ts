import {
  bindConsentTransport, DEFAULT_CONSENT, getConsent, onChange, type ConsentState,
} from '../vendor/docs-ds/rio-consent/index.ts'

export function startDocsMeasurement(essentialOnly: boolean) {
  const host = window as Window & {
    dataLayer?: unknown[]
    rdbConsent?: { subscribe(listener: (state: ConsentState) => void): boolean }
  }
  const layer = host.dataLayer ??= []
  function gtag(..._args: unknown[]) { layer.push(arguments) }
  function effective(state: ConsentState): ConsentState {
    return { ...DEFAULT_CONSENT, analytics_storage: essentialOnly ? 'denied' : state.analytics_storage }
  }

  const initial = effective(getConsent())
  gtag('consent', 'default', initial)
  bindConsentTransport((command, state) => gtag('consent', command, effective(state)))
  host.rdbConsent = { subscribe(listener) {
    listener(effective(getConsent()))
    onChange(next => listener(effective(next)))
    return true
  } }

  let loaded = false
  function load() {
    if (loaded) return
    loaded = true
    layer.push({ 'gtm.start': Date.now(), event: 'gtm.js' })
    const script = document.createElement('script')
    script.async = true
    script.src = 'https://www.googletagmanager.com/gtm.js?id=GTM-KZGJ67RF'
    document.head.append(script)
  }
  onChange(snapshot => {
    const consent = effective(snapshot)
    layer.push({ event: 'rdb_consent_update', consent })
    if (consent.analytics_storage === 'granted') { load(); return }
    for (const item of document.cookie.split('; ')) {
      const name = item.split('=')[0]
      if (/^_ga(?:_|$)/.test(name)) {
        for (const domain of ['', '; Domain=docs.reddb.io', '; Domain=reddb.io'])
          document.cookie = name + '=; Max-Age=0; Path=/' + domain
      }
    }
    if (loaded) location.reload()
  })
  for (const link of document.querySelectorAll<HTMLElement>('[data-signup]')) {
    link.addEventListener('click', () => {
      if (effective(getConsent()).analytics_storage === 'granted')
        gtag('event', 'docs_signup_click', { send_to: 'G-VN07HK084H', placement: link.dataset.signup, transport_type: 'beacon' })
    })
  }
  if (initial.analytics_storage === 'granted') load()
}
