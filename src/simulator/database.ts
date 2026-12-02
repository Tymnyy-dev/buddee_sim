import {Pool} from 'pg';
import type {ReplayEvent, ReplayShift} from '../replay_api.js';

const DEFAULT_SCHEMA = process.env.REPLAY_SCHEMA ?? 'buddee';
const EARLIEST_SHIFT = '2025-12-15T00:00:00';
const database = new Pool({
  connectionString: process.env.REPLAY_DATABASE_URL,
  connectionTimeoutMillis: 5000,
  statement_timeout: 120000,
});
database.on('error', error => console.error('Replay database:', error.message));

function sourceSchema(schema = DEFAULT_SCHEMA) {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) {
    throw new Error('Invalid replay schema');
  }
  return `"${schema}"`;
}

/** Lists shifts eligible for replay. */
export async function driverShifts(
  driverId: string | null,
  schema?: string,
  shiftId?: string,
  page?: number,
) {
  const source = sourceSchema(schema);
  const {rows} = await database.query<ReplayShift>(`
    SELECT s.shift_id::text AS id, s.driver_id::text AS "driverId",
           to_char(s.shift_start, 'YYYY-MM-DD"T"HH24:MI:SS') AS start,
           to_char(s.shift_end, 'YYYY-MM-DD"T"HH24:MI:SS') AS "end"
    FROM ${source}.shifts s
    WHERE ($1::bigint IS NULL OR s.driver_id = $1)
      AND ($3::bigint IS NULL OR s.shift_id = $3)
      AND s.shift_id > 0 AND s.driver_id > 0
      AND isfinite(s.shift_start) AND isfinite(s.shift_end)
      AND s.shift_start >= $2::timestamp AND s.shift_end >= s.shift_start
      AND (
        EXISTS (
          SELECT 1 FROM ${source}.feed_snapshots f
          WHERE f.shift_id = s.shift_id AND f.driver_id = s.driver_id
            AND f.ts BETWEEN s.shift_start AND s.shift_end
        ) OR EXISTS (
          SELECT 1 FROM ${source}.smart_notifications n
          WHERE n.shift_id = s.shift_id AND n.driver_id = s.driver_id
            AND isfinite(n.sent_ts)
        ) OR EXISTS (
          SELECT 1 FROM ${source}.bids b
          WHERE b.shift_id = s.shift_id AND b.driver_id = s.driver_id
            AND isfinite(b.bid_ts)
        )
      )
    ORDER BY s.shift_start DESC, s.shift_id, s.driver_id
    LIMIT $4 OFFSET $5
  `, [driverId, EARLIEST_SHIFT, shiftId ?? null,
    page === undefined ? null : 51, (page ?? 0) * 50]);
  return rows;
}

/** Streams one shift timeline in stable source order. */
export async function* shiftEvents(
  schema: string | undefined,
  driverId: string,
  shift: ReplayShift,
  signal: AbortSignal,
) {
  const source = sourceSchema(schema);
  const client = await database.connect();
  try {
    signal.throwIfAborted();
    await client.query('BEGIN READ ONLY');
    await client.query(`
      DECLARE replay_feed NO SCROLL CURSOR FOR
      WITH selected_shift AS (
        SELECT * FROM ${source}.shifts WHERE driver_id = $1 AND shift_id = $2
      ), snapshots AS (
      SELECT f.ts, f.row_id AS sort_id,
             f.row_id::text AS row_id, f.driver_id::text AS driver_id,
             f.shift_id::text AS shift_id,
             to_char(f.ts, 'YYYY-MM-DD"T"HH24:MI:SS.US') AS source_ts,
             f.order_ids::text[] AS order_ids, f.pickup_m,
             f.driver_zone, f.radius_m, cards.orders
      FROM ${source}.feed_snapshots f
      CROSS JOIN LATERAL (
        SELECT COALESCE(jsonb_agg(jsonb_build_object(
          'id', item.order_id::text,
          'pickup', COALESCE('Зона ' || o.from_zone, '—'),
          'destination', COALESCE('Зона ' || o.to_zone, '—'),
          'offeredPrice', COALESCE(o.passenger_price, 0),
          'finalPrice', NULL, 'status', 'open', 'replayed', true,
          'pricingPending', false,
          'createdAt', to_char(COALESCE(o.created_ts, f.ts), 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
          'distanceKm', item.pickup_m / 1000.0,
          'pickup_m', item.pickup_m,
          'tripDistanceKm', o.trip_distance_m / 1000.0,
          'trip_duration_s', o.trip_duration_s,
          'trip_distance_m', o.trip_distance_m,
          'order_row_id', o.row_id::text,
          'created_ts', to_char(o.created_ts, 'YYYY-MM-DD"T"HH24:MI:SS.US'),
          'from_zone', o.from_zone,
          'to_zone', o.to_zone,
          'passenger_price', o.passenger_price,
          'recommended_price', o.recommended_price
        ) ORDER BY item.position), '[]'::jsonb) AS orders
        FROM (
          SELECT order_id, position,
                 f.pickup_m[array_lower(f.pickup_m, 1) + (position - 1)::int] AS pickup_m
          FROM unnest(f.order_ids) WITH ORDINALITY AS entries(order_id, position)
          WHERE order_id IS NOT NULL
        ) item
        LEFT JOIN LATERAL (
          SELECT row_id, created_ts, from_zone, to_zone, passenger_price,
                 recommended_price, trip_distance_m, trip_duration_s
          FROM ${source}.orders
          WHERE order_id = item.order_id AND created_ts <= f.ts
          ORDER BY created_ts DESC, row_id DESC
          LIMIT 1
        ) o ON true
      ) cards
      WHERE f.driver_id = $1 AND f.shift_id = $2
        AND EXISTS (
          SELECT 1 FROM selected_shift s WHERE f.ts BETWEEN s.shift_start AND s.shift_end
        )
      ), timeline AS (
        SELECT s.ts, 1 AS priority, s.sort_id AS row_id,
               'feed_snapshot' AS type, to_jsonb(s) - 'ts' - 'sort_id' AS data
        FROM snapshots s
        UNION ALL
        SELECT event.ts, event.priority, s.row_id, event.type, event.data
        FROM selected_shift s
        CROSS JOIN LATERAL (VALUES
          (s.shift_start, 0, 'shift_start', '{}'::jsonb),
          (s.shift_end, 8, 'shift_end', '{}'::jsonb)
        ) event(ts, priority, type, data)
        UNION ALL
        SELECT event.ts, event.priority, n.row_id, event.type,
               jsonb_build_object('order_id', n.order_id::text, 'wave', n.wave) || event.data
        FROM ${source}.smart_notifications n
        CROSS JOIN LATERAL (VALUES
          (n.sent_ts, 2, 'notification', jsonb_build_object(
            'driver_zone', n.driver_zone, 'price', n.price, 'pickup_m', n.pickup_m)),
          (n.reaction_ts, 3, 'notification_reaction', jsonb_build_object('status', n.status))
        ) event(ts, priority, type, data)
        WHERE n.driver_id = $1 AND n.shift_id = $2
        UNION ALL
        SELECT event.ts, event.priority, b.row_id, event.type,
               jsonb_build_object('order_id', b.order_id::text) || event.data
        FROM ${source}.bids b
        LEFT JOIN LATERAL (
          SELECT cancel_ts
          FROM ${source}.orders o
          WHERE b.outcome = 'cancel' AND o.order_id = b.order_id
            AND o.created_ts <= b.accept_ts AND o.cancel_ts >= b.accept_ts
          ORDER BY o.created_ts DESC, o.row_id DESC
          LIMIT 1
        ) cancelled ON true
        CROSS JOIN LATERAL (VALUES
          (b.bid_ts, 4, 'bid', jsonb_build_object(
            'source', b.source, 'bid_price', b.bid_price,
            'pickup_m', b.pickup_m, 'pickup_s', b.pickup_s)),
          (b.accept_ts, 5, 'driver_selected', '{}'::jsonb),
          (b.done_ts, 6, 'trip_completed', '{}'::jsonb),
          (cancelled.cancel_ts, 7, 'trip_cancelled', '{}'::jsonb)
        ) event(ts, priority, type, data)
        WHERE b.driver_id = $1 AND b.shift_id = $2
      )
      SELECT type, to_char(ts, 'YYYY-MM-DD"T"HH24:MI:SS.US') AS source_ts,
             row_id::text AS row_id, $1::text AS driver_id, $2::text AS shift_id, data
      FROM timeline
      WHERE isfinite(ts)
      ORDER BY ts, priority, row_id::bigint
    `, [driverId, shift.id]);
    while (!signal.aborted) {
      const {rows} = await client.query<ReplayEvent>(
        'FETCH FORWARD 128 FROM replay_feed',
      );
      if (!rows.length) return;
      yield* rows;
    }
  } finally {
    try {
      await client.query('ROLLBACK');
      client.release();
    } catch {
      client.release(true);
    }
  }
}
