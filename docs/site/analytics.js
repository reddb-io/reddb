// Match the landing site's GTM contract. Local previews and offline lab copies
// have no measurement transport.
if (location.hostname === 'docs.reddb.io' && navigator.onLine) {
  const cookie = '__rdb_consent='
  const saved = document.cookie.split('; ').find(entry => entry.startsWith(cookie))
  let choice = {}
  if (saved) {
    try { choice = JSON.parse(decodeURIComponent(saved.slice(cookie.length))) ?? {} } catch {}
  }
  let decided = ['granted', 'denied'].includes(choice.analytics_storage)
  const privacyControl = Boolean(navigator.globalPrivacyControl)
  let allowed = !privacyControl && choice.analytics_storage === 'granted'

  const state = () => ({
    analytics_storage: allowed ? 'granted' : 'denied',
    ad_storage: 'denied', ad_user_data: 'denied', ad_personalization: 'denied',
    functionality_storage: 'granted', security_storage: 'granted',
  })
  const listeners = []
  window.rdbConsent = { subscribe(listener) { listener(state()); listeners.push(listener); return true } }
  const layer = window.dataLayer ??= []
  function gtag() { layer.push(arguments) }
  gtag('consent', 'default', state())
  let loaded = false
  function measure() {
    if (!allowed || loaded) return
    loaded = true
    layer.push({ 'gtm.start': Date.now(), event: 'gtm.js' })
    const script = document.createElement('script')
    script.async = true
    script.src = 'https://www.googletagmanager.com/gtm.js?id=GTM-KZGJ67RF'
    document.head.append(script)
    // The published Google tag sends the initial page_view automatically.
  }

  function choose(accept) {
    decided = true
    allowed = accept && !privacyControl
    const consent = state()
    document.cookie = cookie + encodeURIComponent(JSON.stringify({ ...choice, analytics_storage: consent.analytics_storage })) + '; Max-Age=31536000; Path=/; SameSite=Lax; Secure'
    for (const listener of listeners) listener(consent)
    gtag('consent', 'update', consent)
    layer.push({ event: 'rdb_consent_update', consent })
    if (allowed) measure()
    else {
      for (const item of document.cookie.split('; ')) {
        const name = item.split('=')[0]
        if (/^_ga(?:_|$)/.test(name)) {
          for (const domain of ['', '; Domain=docs.reddb.io', '; Domain=reddb.io'])
            document.cookie = name + '=; Max-Age=0; Path=/' + domain
        }
      }
      if (loaded) location.reload()
    }
  }
  window.docsConsent = { get decided() { return decided }, privacyControl, choose }
  window.dispatchEvent(new Event('rdb:consent-ready'))
  for (const link of document.querySelectorAll('[data-signup]')) {
    link.addEventListener('click', () => {
      if (allowed) gtag('event', 'docs_signup_click', { send_to: 'G-VN07HK084H', placement: link.dataset.signup, transport_type: 'beacon' })
    })
  }
  measure()
}
