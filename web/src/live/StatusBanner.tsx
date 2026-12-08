import type { Health, Session, Snapshot } from './liveTypes.ts'

type Props = {
  connected: boolean
  health: Health
  snapshot: Snapshot | null
}

const SESSIONS: Record<Session, string> = {
  closed: 'market closed',
  pre: 'pre-market',
  regular: 'regular session',
  after: 'after-hours',
  unknown: 'session unknown',
}

function banner({ connected, health, snapshot }: Props): [string, string] {
  if (!connected) return ['grey', 'Connecting to the viz server…']
  if (health === 'paused') {
    return ['red', 'md-gateway-alpaca is not running: no word from it for 3 seconds. The data below is frozen.']
  }
  if (health === 'waiting' || !snapshot) return ['grey', 'Waiting for md-gateway-alpaca…']
  const details = `${snapshot.feed.toUpperCase()} · ${SESSIONS[snapshot.session]} · ${snapshot.rows.length} symbols`
  switch (snapshot.upstream) {
    case 'live':
      return ['green', `LIVE · ${details}`]
    case 'reconnecting':
      return ['amber', `Lost the connection to Alpaca, reconnecting… · ${details}`]
    case 'connecting':
      return ['amber', `Connecting to Alpaca… · ${details}`]
    case 'authfailed':
      return ['red', 'Alpaca rejected the API keys: fix them in .env and restart md-gateway-alpaca']
    default:
      return ['grey', `Alpaca connection: ${snapshot.upstream}`]
  }
}

export function StatusBanner(props: Props) {
  const [tone, text] = banner(props)
  return <div className={`banner ${tone}`}>{text}</div>
}
