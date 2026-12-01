import {Pool} from 'pg';
import type {OrderDates, OrdersRange} from '../replay_api.js';
import {DEFAULT_ENDPOINT, REPLAY_KEY} from './settings.js';

interface ReplayEvent {
  kind:
    | 'create'
    | 'assign'
    | 'complete'
    | 'cancel'
    | 'respond'
    | 'shiftStart'
    | 'shiftEnd';
  key?: string;
  id: string | null;
  time: string;
  pickup: string | null;
  destination: string | null;
  price: number | null;
  driver?: string | null;
  shift?: string | null;
  fare?: number | null;
  last?: boolean | null;
}

const DEFAULT_SCHEMA = process.env.REPLAY_SCHEMA ?? 'buddee';
if (!/^[a-z_][a-z0-9_]{0,62}$/.test(DEFAULT_SCHEMA)) {
  throw new Error('Invalid REPLAY_SCHEMA');
}
const database = new Pool({
  connectionString: process.env.REPLAY_DATABASE_URL,
  connectionTimeoutMillis: 5000,
  statement_timeout: 120000,
});
database.on('error', error => console.error('Replay database:', error.message));

/** Reads the first and last historical order timestamps. */
export async function orderRange(
  schema = DEFAULT_SCHEMA,
): Promise<OrdersRange> {
  const table = `"${schema}".orders`;
  const {
    rows: [range],
  } = await database.query<OrderDates>(`
    SELECT to_char(min(created_ts), 'YYYY-MM-DD"T"HH24:MI:SS') AS first,
           to_char(max(created_ts), 'YYYY-MM-DD"T"HH24:MI:SS') AS last
    FROM ${table}
  `);
  return {
    ...range,
    endpoint: DEFAULT_ENDPOINT,
    replayDrivers: Boolean(REPLAY_KEY),
  };
}

/** Streams historical events in batches from a read-only cursor. */
export async function* replayEvents(
  from: string,
  excludedDriverIds: string[],
  signal: AbortSignal,
  schema = DEFAULT_SCHEMA,
) {
  const table = `"${schema}".orders`;
  const bids = `"${schema}".bids`;
  const shifts = `"${schema}".shifts`;
  const client = await database.connect();
  let releaseError: Error | undefined;
  try {
    signal.throwIfAborted();
    await client.query('BEGIN READ ONLY');
    await client.query(
      `
      DECLARE replay_orders NO SCROLL CURSOR FOR
      ${
        REPLAY_KEY
          ? `SELECT timeline.*, to_char(ts, 'YYYY-MM-DD"T"HH24:MI:SS') AS time
      FROM (
      SELECT o.row_id AS key, o.order_id AS id, e.ts, e.kind,
             o.from_zone AS pickup, o.to_zone AS destination, o.passenger_price AS price,
             e.driver, e.shift, e.fare, e.last, e.priority, e.sequence
      FROM ${table} o
      LEFT JOIN LATERAL (
        SELECT driver_id, COALESCE(bid_price, o.final_price, o.passenger_price) AS fare,
               accept_ts, done_ts
        FROM ${bids}
        WHERE order_id = o.order_id AND driver_id IS NOT NULL AND accept_ts >= o.created_ts
        ORDER BY accept_ts, row_id
        LIMIT 1
      ) winner ON winner.driver_id <> ALL($2::bigint[])
      CROSS JOIN LATERAL (
        SELECT event.*, lead(ts) OVER (ORDER BY ts, priority, sequence) IS NULL AS last
        FROM (
          VALUES (o.created_ts, 'create', 0, 0::bigint, NULL::bigint, NULL::bigint, NULL::integer),
                 (winner.accept_ts, 'assign', 3, 0, winner.driver_id, NULL, winner.fare),
                 (winner.done_ts, 'complete',
                  CASE WHEN winner.done_ts > winner.accept_ts THEN 1 ELSE 4 END, 0, winner.driver_id, NULL, NULL),
                 (o.cancel_ts, 'cancel',
                  CASE WHEN o.cancel_ts > winner.accept_ts THEN 1 ELSE 4 END, 0, NULL, NULL, NULL)
          UNION ALL
          SELECT COALESCE(b.bid_ts, b.accept_ts), 'respond', 2, b.row_id, b.driver_id, b.shift_id,
                 COALESCE(b.bid_price, o.final_price, o.passenger_price)
          FROM ${bids} b
          WHERE b.order_id = o.order_id AND b.driver_id <> ALL($2::bigint[])
            AND COALESCE(b.bid_ts, b.accept_ts) <= COALESCE(winner.accept_ts, 'infinity'::timestamp)
            AND COALESCE(b.bid_ts, b.accept_ts) <= COALESCE(o.cancel_ts, 'infinity'::timestamp)
        ) AS event(ts, kind, priority, sequence, driver, shift, fare)
        WHERE ts >= o.created_ts
      ) e
      WHERE o.created_ts >= $1::timestamp
      UNION ALL
      SELECT s.row_id, NULL, e.ts, e.kind, NULL, NULL, NULL,
             s.driver_id, s.shift_id, NULL, NULL, e.priority, 0
      FROM ${shifts} s
      CROSS JOIN LATERAL (
        VALUES (GREATEST(s.shift_start, $1::timestamp), 'shiftStart', -1),
               (s.shift_end, 'shiftEnd', 5)
      ) e(ts, kind, priority)
      WHERE s.shift_end >= $1::timestamp AND s.shift_end >= s.shift_start
        AND s.shift_id IS NOT NULL AND s.driver_id <> ALL($2::bigint[])
      ) timeline
      ORDER BY ts, priority, key, sequence`
          : `
      SELECT order_id AS id, to_char(created_ts, 'YYYY-MM-DD"T"HH24:MI:SS') AS time,
             from_zone AS pickup, to_zone AS destination, passenger_price AS price,
             'create' AS kind
      FROM ${table}
      WHERE created_ts >= $1::timestamp
      ORDER BY created_ts, row_id`
      }
    `,
      REPLAY_KEY ? [from, excludedDriverIds] : [from],
    );
    while (!signal.aborted) {
      const {rows} = await client.query<ReplayEvent>(
        'FETCH FORWARD 256 FROM replay_orders',
      );
      if (!rows.length) {
        return;
      }
      yield* rows;
    }
  } finally {
    try {
      await client.query('ROLLBACK');
    } catch (error) {
      releaseError = error instanceof Error ? error : new Error(String(error));
    }
    client.release(releaseError);
  }
}
