import { openEmbedded } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'
import { flightQuery } from './docs-flights'

// A new worker and an unnamed database keep each run independent of OPFS and previous runs.
export async function openRouteLab(direct: number) {
  if (!Number.isSafeInteger(direct) || direct < 0 || direct > 1000000) throw new Error('Enter a direct fare between 0 and 1000000 cents.')
  const initialSql = [
    'CREATE GRAPH flight_network',
    "INSERT INTO flight_network NODE (label) VALUES ('LIS'),('MAD'),('FCO'),('CIA')",
    "INSERT INTO flight_network EDGE (label,from,to,weight) VALUES " +
      "('flight','LIS','FCO'," + direct + "),('flight','LIS','MAD',4000),('flight','MAD','CIA',5500)",
  ]
  const worker = new RedDBWorker()
  try { return await openEmbedded({ worker, initialSql }) }
  catch (error) { worker.terminate(); throw error }
}

export function bindRouteLab(form: HTMLFormElement, run: (sql: string, direct: number) => void) {
  const params = new URLSearchParams(location.search)
  const selects = [...form.querySelectorAll('select')]
  for (const select of selects) {
    const value = params.get(select.name)
    if (value !== null && [...select.options].some(option => option.value === value)) select.value = value
  }
  const fare = form.querySelector('input')!
  const saved = params.get(fare.name)
  if (saved !== null && /^\d{1,7}$/.test(saved) && Number(saved) <= 1000000) fare.value = saved
  const code = form.querySelector('code')!
  function preview() {
    const data = new FormData(form)
    const mode = data.get('algorithm') === 'dijkstra' ? 'flight-fare' : 'flight-stops'
    code.textContent = flightQuery(mode, [String(data.get('source'))], String(data.get('targets')).split(','))
  }
  function remember() {
    preview()
    if (!fare.validity.valid) return
    const url = new URL(location.href)
    for (const field of [...selects, fare]) url.searchParams.set(field.name, field.value)
    history.replaceState(history.state, '', url)
  }
  function submit(event: SubmitEvent) {
    event.preventDefault()
    remember()
    if (form.reportValidity()) run(code.textContent!, fare.valueAsNumber)
  }
  form.querySelector('fieldset')!.disabled = false
  preview()
  form.addEventListener('input', remember)
  form.addEventListener('submit', submit)
  return () => { form.removeEventListener('input', remember); form.removeEventListener('submit', submit) }
}
