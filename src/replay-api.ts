export type Counter = 'sent' | 'accepted' | 'assigned' | 'rejected' | 'activeShifts'

type JournalEvent = 'connection' | 'send' | 'ack' | 'rejected' | 'shiftStart' | 'shiftEnd'
  | 'respond' | 'assigned' | 'actionRejected' | 'complete' | 'cancel' | 'done' | 'error' | 'stop'

export type ReplayUpdate = Partial<Record<Counter, number>> & { message: string } & (
  | { event: JournalEvent; time?: string }
  | { event: 'paused'; time: string }
  | { event: 'resumed'; time: string; speed: number }
)

export type OrderDates = { first: string; last: string } | { first: null; last: null }

export type OrdersRange = OrderDates & {
  endpoint: string
  replayDrivers: boolean
}
