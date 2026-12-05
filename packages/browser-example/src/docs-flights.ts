import Heap from 'mnemonist/heap.js'
import type { Result, Rows } from './docs-graph'

export type FlightMode = 'flight-stops' | 'flight-fare'
export function isFlightMode(mode: string): mode is FlightMode {
  return mode === 'flight-stops' || mode === 'flight-fare'
}

type Leg = { origin: string; destination: string; minutes: number; cents: number; index: number }
const eur = new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'EUR' })

export function planFlight(data: Rows, airports: ReadonlyMap<string, string>, from: string, to: string, mode: FlightMode): Result {
  const fields = ['origin', 'destination', 'minutes', 'fare_cents'].map(name => data.columns.indexOf(name))
  if (fields.includes(-1)) throw new Error('The flight query must return origin, destination, minutes and fare_cents.')
  const outgoing = new Map<string, Leg[]>()
  for (const [index, row] of data.rows.entries()) {
    const [origin, destination, minutes, cents] = fields.map(i => row[i])
    if (typeof origin !== 'string' || typeof destination !== 'string' || !airports.has(origin) || !airports.has(destination)) {
      throw new Error('Each flight endpoint must be a code in flight_airports.')
    }
    if (typeof cents !== 'number' || !Number.isSafeInteger(cents) || cents < 0 ||
        typeof minutes !== 'number' || !Number.isSafeInteger(minutes) || minutes < 0) {
      throw new Error('Fares in cents and durations in minutes must be non-negative integers.')
    }
    const legs = outgoing.get(origin) ?? []
    legs.push({ origin, destination, cents, minutes, index })
    outgoing.set(origin, legs)
  }

  // Start at every airport serving the departure city. Changing airports mid-trip requires an edge.
  const queue: string[] = []
  let head = 0, sequence = 0
  const heap = new Heap<{ code: string; cost: number; order: number }>((a, b) => a.cost - b.cost || a.order - b.order)
  function enqueue(code: string, cost: number) {
    if (mode === 'flight-stops') queue.push(code)
    else heap.push({ code, cost, order: sequence++ })
  }
  const cost = new Map<string, number>(), previous = new Map<string, Leg>()
  for (const [code, city] of airports) {
    if (city === from) { enqueue(code, 0); cost.set(code, 0) }
  }
  if (!cost.size || ![...airports.values()].includes(to)) throw new Error('Choose cities served by the airport catalog.')
  const columns = ['From', 'To', 'Flight (min)', 'Fare']
  if (from === to) return { columns, rows: [], summary: 'Already in ' + to + ' · 0 flights · ' + eur.format(0) }

  while (head < queue.length || heap.size) {
    const cheapest = heap.pop()
    if (cheapest && cheapest.cost !== cost.get(cheapest.code)) continue
    const current = cheapest ? cheapest.code : queue[head++]
    if (airports.get(current) === to) {
      const legs: Leg[] = []
      for (let leg = previous.get(current); leg; leg = previous.get(leg.origin)) legs.push(leg)
      legs.reverse()
      const path = [legs[0].origin, ...legs.map(leg => leg.destination)]
      const connections = legs.length - 1
      const fare = eur.format(legs.reduce((sum, leg) => sum + leg.cents, 0) / 100)
      return { columns, path, pathEdges: legs.map(leg => leg.index),
        rows: legs.map(leg => [leg.origin, leg.destination, leg.minutes, eur.format(leg.cents / 100)]),
        summary: path.join(' → ') + ' · ' + connections + (connections === 1 ? ' connection' : ' connections') + ' · ' + fare }
    }
    for (const leg of outgoing.get(current) ?? []) {
      const nextCost = cost.get(current)! + (mode === 'flight-fare' ? leg.cents : 1)
      if (nextCost >= (cost.get(leg.destination) ?? Infinity)) continue
      cost.set(leg.destination, nextCost)
      previous.set(leg.destination, leg)
      enqueue(leg.destination, nextCost)
    }
  }
  return { columns, rows: [], summary: 'No flight route from ' + from + ' to ' + to + ' in this dataset.' }
}
