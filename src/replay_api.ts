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
  snapshot?: FeedSnapshot;
  replayEvent?: ReplayEvent;
} & (
    | {event: JournalEvent; time?: string}
    | {event: 'paused'; time: string}
    | {event: 'resumed'; time: string; speed: number}
  );

/** Source snapshot and the compatible order projection for display. */
export interface FeedSnapshot {
  row_id: string;
  driver_id: string;
  shift_id: string;
  source_ts: string;
  order_ids: Array<string | null> | null;
  pickup_m: Array<number | null> | null;
  driver_zone: string | null;
  radius_m: number | null;
  orders: Record<string, unknown>[];
}

/** One timestamped record in the historical shift timeline. */
export type ReplayEvent = {
  source_ts: string;
  row_id: string;
  driver_id: string;
  shift_id: string;
} & (
  | {type: 'feed_snapshot'; data: FeedSnapshot}
  | {
    type: 'shift_start' | 'shift_end' | 'notification' | 'notification_reaction' |
      'bid' | 'driver_selected' | 'trip_completed' | 'trip_cancelled';
    data: Record<string, unknown>;
  }
);

/** Local time boundaries and ID for a selectable shift. */
export interface ReplayShift {
  id: string;
  driverId: string;
  start: string;
  end: string;
}

/** Current state and retained journal of a background replay. */
export interface BackgroundReplay {
  offset: number;
  events: ReplayUpdate[];
  counters: Partial<Record<Counter, number>>;
  speed: number;
  pausedAt?: string;
  result?: 'done' | 'error' | 'stop';
}
