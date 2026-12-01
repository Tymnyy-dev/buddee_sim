/** Counter keys included in the replay event stream. */
export type Counter =
  | 'sent'
  | 'accepted'
  | 'assigned'
  | 'rejected'
  | 'activeShifts';

type JournalEvent =
  | 'connection'
  | 'send'
  | 'ack'
  | 'rejected'
  | 'shiftStart'
  | 'shiftEnd'
  | 'respond'
  | 'assigned'
  | 'actionRejected'
  | 'complete'
  | 'cancel'
  | 'done'
  | 'error'
  | 'stop';

/** A replay journal entry with any updated counters. */
export type ReplayUpdate = Partial<Record<Counter, number>> & {
  message: string;
} & (
    | {event: JournalEvent; time?: string}
    | {event: 'paused'; time: string}
    | {event: 'resumed'; time: string; speed: number}
  );

/** Order date bounds, or null bounds when there are no orders. */
export type OrderDates =
  | {first: string; last: string}
  | {first: null; last: null};

/** Order date bounds and the backend settings used by the UI. */
export type OrdersRange = OrderDates & {
  endpoint: string;
  replayDrivers: boolean;
};

/** Current state and retained journal of a background replay. */
export interface BackgroundReplay {
  offset: number;
  events: ReplayUpdate[];
  counters: Partial<Record<Counter, number>>;
  speed: number;
  pausedAt?: string;
  result?: 'done' | 'error' | 'stop';
}
