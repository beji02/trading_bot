import { getJson } from '../api.ts'
import type { LiveBar } from './liveTypes.ts'

export function fetchTodayBars(symbol: string): Promise<LiveBar[]> {
  return getJson<LiveBar[]>('/api/live/bars', { symbol })
}

async function changeWatchlist(method: 'POST' | 'DELETE', symbol: string): Promise<string> {
  const response = await fetch(`/api/live/watchlist/${encodeURIComponent(symbol)}`, { method })
  if (!response.ok) {
    throw new Error(await response.text())
  }
  const answer = (await response.json()) as { message: string }
  return answer.message
}

export function addSymbol(symbol: string): Promise<string> {
  return changeWatchlist('POST', symbol)
}

export function removeSymbol(symbol: string): Promise<string> {
  return changeWatchlist('DELETE', symbol)
}
