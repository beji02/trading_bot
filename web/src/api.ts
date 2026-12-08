export type Feed = 'iex' | 'sip'
export type Timeframe = '1Min' | '5Min' | '15Min' | '1Hour' | '1Day'
export type Session = 'all' | 'regular'

export type Catalog = Partial<Record<Feed, Record<string, string[]>>>

export type ChartBar = {
  time: number
  open: number
  high: number
  low: number
  close: number
  volume: number
  trade_count: number
  vwap: number
  extended: boolean
}

export type DayQuality = {
  date: string
  feed: Feed
  bars: number
  regular_bars: number
}

export type DateRange = {
  symbol: string
  start: string
  end: string
}

export type BarQuery = DateRange & {
  feed: Feed
  timeframe: Timeframe
  session: Session
}

export async function getJson<T>(path: string, params: Record<string, string> = {}): Promise<T> {
  const response = await fetch(`${path}?${new URLSearchParams(params)}`)
  if (!response.ok) {
    throw new Error(`${response.status}: ${await response.text()}`)
  }
  return (await response.json()) as T
}

export function fetchCatalog(): Promise<Catalog> {
  return getJson<Catalog>('/api/catalog')
}

export function fetchBars(query: BarQuery): Promise<ChartBar[]> {
  return getJson<ChartBar[]>('/api/bars', query)
}

export function fetchQuality(range: DateRange): Promise<DayQuality[]> {
  return getJson<DayQuality[]>('/api/quality', range)
}

export function symbolsIn(catalog: Catalog): string[] {
  const symbols = Object.values(catalog).flatMap((bySymbol) => Object.keys(bySymbol ?? {}))
  return [...new Set(symbols)].sort()
}

export function datesFor(catalog: Catalog, symbol: string): string[] {
  const dates = Object.values(catalog).flatMap((bySymbol) => bySymbol?.[symbol] ?? [])
  return [...new Set(dates)].sort()
}
