import { openPrivateLab } from './private-lab'

type Entry = { sql: string; began: number; durationMs: number; responseBody: string; error?: string }
type Decision = 'COMMIT' | 'ROLLBACK'
type Hooks = {
  acquire: () => boolean
  release: () => void
  record: (entry: Entry) => void
  show: (decision: Decision, rows: [string, number][]) => void
}

const euros = new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'EUR' })
export function formatFare(cents: number) { return euros.format(cents / 100) }

const readPrice = "SELECT cents FROM fare_quotes WHERE route = 'GIG-LHR'"

export function bindFareTransaction(form: HTMLFormElement, hooks: Hooks) {
  const fieldset = form.querySelector('fieldset')!
  const price = form.querySelector('input')!
  const stage = form.querySelector<HTMLButtonElement>('button[value=stage]')!
  const endings = form.querySelectorAll<HTMLButtonElement>('button:not([value=stage])')
  const status = form.querySelector<HTMLElement>('[role=status]')!
  let db: Awaited<ReturnType<typeof openPrivateLab>> | undefined
  let reads: [string, number][] = []

  function controls() {
    fieldset.disabled = false
    price.disabled = stage.disabled = Boolean(db)
    for (const button of endings) button.disabled = !db
  }

  async function query(sql: string) {
    const began = performance.now()

    try {
      const data = await db!.query(sql)
      hooks.record({ sql, began, durationMs: performance.now() - began, responseBody: JSON.stringify(data) })
      return data
    } catch (e) {
      const error = e instanceof Error ? e.message : String(e)
      hooks.record({ sql, began, durationMs: performance.now() - began, responseBody: '', error })
      throw e
    }
  }

  async function read(label: string) {
    const value = (await query(readPrice)).rows[0]?.[0]
    if (typeof value !== 'number') throw new Error('The fare query did not return a price.')
    reads.push([label, value])
    return value
  }

  async function close() {
    const handle = db
    db = undefined
    await handle?.close()
  }

  async function submit(event: SubmitEvent) {
    event.preventDefault()
    const action = (event.submitter as HTMLButtonElement | null)?.value
    if (action !== 'stage' && action !== 'COMMIT' && action !== 'ROLLBACK') return
    if ((action === 'stage' && db) || (action !== 'stage' && !db)) return
    if (!form.reportValidity() || !hooks.acquire()) return
    fieldset.disabled = true
    try {
      if (action === 'stage') {
        const cents = Math.round(price.valueAsNumber * 100)
        if (!Number.isSafeInteger(cents) || cents < 0 || cents > 1000000) throw new Error('Enter a fare between €0.00 and €10,000.00.')
        status.textContent = 'Opening the private fare table…'
        db = await openPrivateLab()
        reads = []
        await query('CREATE TABLE fare_quotes (route TEXT, cents INT)')
        await query("INSERT INTO fare_quotes (route, cents) VALUES ('GIG-LHR', 108025)")
        await read('Before BEGIN')
        await query('BEGIN')
        await query("UPDATE fare_quotes SET cents = " + cents + " WHERE route = 'GIG-LHR'")
        const pending = await read('After UPDATE')
        status.textContent = 'Pending price: ' + formatFare(pending) + '. Choose COMMIT or ROLLBACK.'
      } else {
        await query(action)
        const final = await read('After ' + action)
        await close()
        status.textContent = action + ' completed. Final price: ' + formatFare(final) + '.'
        hooks.show(action, reads)
      }
    } catch (e) {
      status.textContent = e instanceof Error ? e.message : String(e)
      await close()
    } finally {
      controls()
      hooks.release()
    }
  }

  controls()
  form.addEventListener('submit', submit)
  return () => { form.removeEventListener('submit', submit); void close() }
}
