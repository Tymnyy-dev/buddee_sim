import { createHmac, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { performance } from 'node:perf_hooks'
import { setTimeout as delay } from 'node:timers/promises'
import pg from 'pg'
import WebSocket, { type ClientOptions, type RawData } from 'ws'
import type { OrderDates, OrdersRange, ReplayUpdate } from './replay-api.js'

interface Run {
  speed: number
  pauseRequested: boolean
  changed: AbortController
}

interface ReplayConfig {
  url: URL
  from: string
  fromTime: number
  speed: number
  excludedDriverIds: string[]
}

interface ReplayEvent {
  kind: 'create' | 'assign' | 'complete' | 'cancel' | 'respond' | 'shiftStart' | 'shiftEnd'
  key?: string
  id: string | null
  time: string
  pickup: string | null
  destination: string | null
  price: number | null
  driver?: string | null
  shift?: string | null
  fare?: number | null
  last?: boolean | null
}

interface BackendMessage {
  type: string
  requestId?: string
  actor?: { role: string; id: string }
  orderId?: string
  code?: string
  message?: string
}

type BackendCommand =
  | { type: 'order.create'; pickup: string; destination: string; price: number; replayAt: string }
  | { type: 'order.respond'; orderId?: string; decision: 'accept' | 'counter'; price?: number | null; replayAt: string }
  | { type: 'order.select'; orderId?: string; driverId: string; price?: number | null }
  | { type: 'order.cancel' | 'order.complete'; orderId?: string }

type Publish = (event: ReplayUpdate) => Promise<void>

const runs = new Map<string, Run>()

const assets = new Map<string, [string, string]>([
  ['/', ['../src/web/index.html', 'text/html']],
  ['/app.js', ['./web/app.js', 'text/javascript']],
  ['/style.css', ['../src/web/style.css', 'text/css']],
])

const schema = process.env.REPLAY_SCHEMA ?? 'buddee'
if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) throw new Error('Invalid REPLAY_SCHEMA')
const table = `"${schema}".orders`
const bids = `"${schema}".bids`
const shifts = `"${schema}".shifts`
const database = new pg.Pool({
  connectionString: process.env.REPLAY_DATABASE_URL,
  connectionTimeoutMillis: 5000,
  statement_timeout: 120000,
})
database.on('error', error => console.error('Replay database:', error.message))
const defaultEndpoint = process.env.BACKEND_WS_URL ?? 'ws://127.0.0.1:8080/ws'

const replayKey = process.env.REPLAY_DRIVER_KEY
if (replayKey && !/^[a-f0-9]{64}$/.test(replayKey)) {
  throw new Error('REPLAY_DRIVER_KEY must be a 32-byte lowercase hex key')
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error)
}

function parseTime(value: unknown) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$/.test(value)) return NaN
  // PostgreSQL source timestamps have no timezone. UTC arithmetic preserves their wall-clock values.
  const time = Date.parse(value + 'Z')
  return Number.isFinite(time) && new Date(time).toISOString().slice(0, 19) === value ? time : NaN
}

async function orderRange(): Promise<OrdersRange> {
  const { rows: [range] } = await database.query<OrderDates>(`
    SELECT to_char(min(created_ts), 'YYYY-MM-DD"T"HH24:MI:SS') AS first,
           to_char(max(created_ts), 'YYYY-MM-DD"T"HH24:MI:SS') AS last
    FROM ${table}
  `)
  return { ...range, endpoint: defaultEndpoint, replayDrivers: Boolean(replayKey) }
}

async function* replayEvents(from: string, excludedDriverIds: string[], signal: AbortSignal) {
  const client = await database.connect()
  let releaseError: Error | undefined
  try {
    signal.throwIfAborted()
    await client.query('BEGIN READ ONLY')
    await client.query(`
      DECLARE replay_orders NO SCROLL CURSOR FOR
      ${replayKey ? `SELECT timeline.*, to_char(ts, 'YYYY-MM-DD"T"HH24:MI:SS') AS time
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
      ORDER BY ts, priority, key, sequence` : `
      SELECT order_id AS id, to_char(created_ts, 'YYYY-MM-DD"T"HH24:MI:SS') AS time,
             from_zone AS pickup, to_zone AS destination, passenger_price AS price,
             'create' AS kind
      FROM ${table}
      WHERE created_ts >= $1::timestamp
      ORDER BY created_ts, row_id`}
    `, replayKey ? [from, excludedDriverIds] : [from])
    while (!signal.aborted) {
      const { rows } = await client.query<ReplayEvent>('FETCH FORWARD 256 FROM replay_orders')
      if (!rows.length) return
      yield* rows
    }
  } finally {
    try {
      await client.query('ROLLBACK')
    } catch (error) {
      releaseError = error instanceof Error ? error : new Error(String(error))
    }
    client.release(releaseError)
  }
}

async function readJson(request: IncomingMessage): Promise<Record<string, unknown>> {
  let body = ''
  for await (const chunk of request) {
    body += chunk
    if (body.length > 32768) throw new Error('Слишком большой запрос')
  }

  return body ? JSON.parse(body) : {}
}

function validateSpeed(speed: unknown): asserts speed is number {
  if (typeof speed !== 'number' || !Number.isFinite(speed) || (speed !== 0 && (speed < 1 || speed > 10000))) {
    throw new Error('Скорость должна быть от 1 до 10000 или 0 для запуска без пауз')
  }
}

async function readConfig(request: IncomingMessage): Promise<ReplayConfig> {
  const { endpoint, from, speed, excludeDrivers = '' } = await readJson(request)
  const url = new URL(String(endpoint))
  if (!['ws:', 'wss:'].includes(url.protocol) || url.username || url.password || url.hash) {
    throw new Error('Укажите корректный адрес ws:// или wss://')
  }
  if (replayKey && url.href !== new URL(defaultEndpoint).href) {
    throw new Error('Для воспроизведения назначений используйте адрес из BACKEND_WS_URL')
  }
  const fromTime = parseTime(from)
  if (typeof from !== 'string' || !Number.isFinite(fromTime)) throw new Error('Укажите дату и время начала')
  validateSpeed(speed)

  if (typeof excludeDrivers !== 'string') throw new Error('Укажите ID водителей текстом')
  const excludedDriverIds = excludeDrivers.split(/[\s,;]+/).filter(Boolean)
  if (excludedDriverIds.some(id => !/^\d{1,19}$/.test(id) || BigInt(id) < 1n || BigInt(id) > 9223372036854775807n)) {
    throw new Error('ID водителей должны быть положительными целыми числами')
  }

  return { url, from, fromTime, speed, excludedDriverIds }
}

function nextMessage(socket: WebSocket, predicate: (message: BackendMessage) => boolean, signal: AbortSignal) {
  return new Promise<BackendMessage>((resolve, reject) => {
    const timeout = setTimeout(() => finish(new Error('Сервер не ответил за 10 секунд')), 10000)
    const abort = () => finish(signal.reason)
    const closed = () => finish(new Error('WebSocket закрыт'))
    const failed = (error: Error) => finish(new Error(`Ошибка соединения WebSocket: ${error.message}`))
    const received = (data: RawData) => {
      try {
        const message: BackendMessage = JSON.parse(data.toString())
        if (predicate(message)) finish(null, message)
      } catch (error) {
        finish(error)
      }
    }

    function finish(error: unknown, message?: BackendMessage) {
      clearTimeout(timeout)
      signal.removeEventListener('abort', abort)
      socket.off('message', received)
      socket.off('close', closed)
      socket.off('error', failed)
      if (message) resolve(message)
      else reject(error)
    }

    socket.on('message', received)
    socket.once('close', closed)
    socket.once('error', failed)
    signal.addEventListener('abort', abort, { once: true })
    if (signal.aborted) abort()
  })
}

function openSocket(url: URL, options: ClientOptions = {}) {
  const socket = new WebSocket(url, {
    handshakeTimeout: 10000,
    maxPayload: 4 * 1024 * 1024,
    ...options,
  })
  socket.on('error', () => {})
  return socket
}

async function sendCommand(socket: WebSocket, command: BackendCommand, signal: AbortSignal, onSend?: () => Promise<void>) {
  signal.throwIfAborted()
  if (socket.readyState !== WebSocket.OPEN) throw new Error('WebSocket закрыт')
  const requestId = randomUUID()
  const result = nextMessage(socket, message =>
    message.requestId === requestId && ['ack', 'error'].includes(message.type), signal)
  socket.send(JSON.stringify({ ...command, requestId }), error => {
    if (error) socket.terminate()
  })
  const [reply] = await Promise.all([result, onSend?.()])
  return reply
}

async function driverCommand(url: URL, driverId: string, command: BackendCommand, signal: AbortSignal) {
  signal.throwIfAborted()
  if (!replayKey) throw new Error('REPLAY_DRIVER_KEY is missing')
  const signature = createHmac('sha256', Buffer.from(replayKey, 'hex')).update(driverId).digest('hex')
  const socket = openSocket(url, { headers: { Authorization: `Bearer ${driverId}_${signature}` } })
  try {
    const { actor } = await nextMessage(socket, message => message.type === 'session.ready', signal)
    if (actor?.role !== 'driver' || actor.id !== driverId) {
      throw new Error('Бэкенд не открыл сессию исторического водителя')
    }
    return await sendCommand(socket, command, signal)
  } finally {
    socket.terminate()
  }
}

async function simulate(config: ReplayConfig, run: Run, publish: Publish, signal: AbortSignal) {
  const socket = openSocket(config.url)
  const cancel = () => socket.terminate()
  signal.addEventListener('abort', cancel, { once: true })

  try {
    const { actor } = await nextMessage(socket, message => message.type === 'session.ready', signal)
    if (actor?.role !== 'passenger') throw new Error('Бэкенд не открыл пассажирскую сессию')
    await publish({ event: 'connection', message: 'Пассажирская сессия открыта' })

    let sent = 0
    let rejected = 0
    let assigned = 0
    let assignmentRejected = 0
    const replayed = new Map<string | undefined, { orderId?: string; assigned: boolean }>()
    const activeShifts = new Set<string>()
    let startedAt
    let anchorPosition = config.fromTime
    let position = anchorPosition

    for await (const event of replayEvents(config.from, config.excludedDriverIds, signal)) {
      signal.throwIfAborted()
      const { key, id, time, kind, pickup, destination, price, driver, shift, fare, last } = event
      const timeMs = parseTime(time)
      const shiftEvent = kind === 'shiftStart' || kind === 'shiftEnd'
      if (!shiftEvent) {
        if (!id || !Number.isFinite(timeMs) || !pickup || !destination ||
            price === null || !Number.isInteger(price) || price < 1) {
          throw new Error(`Некорректные данные заказа ${id ?? 'без ID'} в PostgreSQL`)
        }
        if (kind !== 'create' && !replayed.has(key)) continue
      }

      startedAt ??= performance.now()
      while (true) {
        signal.throwIfAborted()
        if (socket.readyState !== WebSocket.OPEN) throw new Error('WebSocket закрыт')
        const now = performance.now()
        const changed = run.changed.signal
        const waitSignal = AbortSignal.any([signal, changed])
        const speed = run.speed
        if (run.pauseRequested) {
          const savedPosition = speed === 0 ? position
            : Math.min(timeMs, anchorPosition + (now - startedAt) * speed)
          const savedTime = new Date(savedPosition).toISOString().slice(0, 19)
          await publish({ event: 'paused', time: savedTime, message: 'Позиция воспроизведения сохранена' })
          if (socket.readyState !== WebSocket.OPEN) throw new Error('WebSocket закрыт')
          try {
            await once(socket, 'close', { signal: waitSignal })
          } catch (error) {
            if (!changed.aborted || signal.aborted) throw error
          }
          if (socket.readyState !== WebSocket.OPEN) throw new Error('WebSocket закрыт')
          anchorPosition = savedPosition
          startedAt = performance.now()
          const message = run.speed === 0 ? 'Воспроизведение продолжено без пауз'
            : `Воспроизведение продолжено со скоростью ×${run.speed}`
          await publish({ event: 'resumed', time: savedTime, speed: run.speed, message })
          continue
        }
        if (speed === 0) break
        const wait = startedAt + (timeMs - anchorPosition) / speed - now
        if (wait <= 0) break
        try {
          await delay(Math.min(wait, 1000), undefined, { signal: waitSignal })
        } catch (error) {
          if (!changed.aborted || signal.aborted) throw error
        }
      }
      position = timeMs

      const shiftKey = `${driver}:${shift}`
      if (shiftEvent) {
        if (kind === 'shiftStart') activeShifts.add(shiftKey)
        else activeShifts.delete(shiftKey)
        await publish({
          event: kind, time, activeShifts: activeShifts.size,
          message: `Водитель №${driver} · смена №${shift}`,
        })
        continue
      }

      if (kind === 'create' && price !== null) {
        const command: Extract<BackendCommand, { type: 'order.create' }> = {
          type: 'order.create', pickup: `Зона ${pickup}`, destination: `Зона ${destination}`, price,
          replayAt: new Date(timeMs).toISOString(),
        }
        const reply = await sendCommand(socket, command, signal, () => publish({
          event: 'send', time, sent: ++sent,
          message: `Заказ №${id} · ${command.pickup} → ${command.destination} · ${price} ₽`,
        }))
        if (reply.type === 'error') {
          await publish({ event: 'rejected', time, message: `Заказ №${id} · ${reply.code} — ${reply.message}`, rejected: ++rejected })
        } else {
          if (last === false) replayed.set(key, { orderId: reply.orderId, assigned: false })
          await publish({ event: 'ack', time, message: `Заказ №${id} → ${reply.orderId}`, accepted: sent - rejected })
        }
        continue
      }

      const order = replayed.get(key)
      if (!order || kind === 'create') continue
      const { orderId } = order
      if (last) replayed.delete(key)
      if (kind === 'complete' && !order.assigned) continue
      if (kind === 'respond' && !activeShifts.has(shiftKey)) {
        await publish({
          event: 'actionRejected', time,
          message: `Заказ №${id} · водитель №${driver} вне смены №${shift ?? '—'}`,
        })
        continue
      }

      const driverId = `replay-driver-${driver}`
      let reply
      if (kind === 'respond') {
        reply = await driverCommand(config.url, driverId, {
          type: 'order.respond', orderId, decision: fare === price ? 'accept' : 'counter', price: fare,
          replayAt: new Date(timeMs).toISOString(),
        }, signal)
      } else if (kind === 'assign') {
        reply = await sendCommand(socket, { type: 'order.select', orderId, driverId, price: fare }, signal)
      } else if (kind === 'cancel') {
        reply = await sendCommand(socket, { type: 'order.cancel', orderId }, signal)
      } else {
        reply = await driverCommand(config.url, driverId, { type: 'order.complete', orderId }, signal)
      }

      if (reply.type === 'error') {
        if (kind === 'assign') assignmentRejected++
        await publish({
          event: 'actionRejected', time,
          message: `Заказ №${id} · ${reply.code} — ${reply.message}`,
        })
      } else if (kind === 'assign') {
        order.assigned = true
        await publish({
          event: 'assigned', time, assigned: ++assigned,
          message: `Пассажир выбрал водителя №${driver} для заказа №${id} за ${fare} ₽`,
        })
      } else {
        const message = kind === 'cancel'
          ? `Пассажир отменил заказ №${id}`
          : kind === 'respond'
            ? `Водитель №${driver} откликнулся на заказ №${id} за ${fare} ₽`
            : `Водитель №${driver} завершил поездку по заказу №${id}`
        await publish({ event: kind, time, message })
      }
    }

    await publish({
      event: 'done',
      message: sent ? `Создано ${sent - rejected} из ${sent}, назначено ${assigned}, отказов в назначении ${assignmentRejected}` : 'Заказов за выбранный период нет',
      rejected,
    })
  } finally {
    signal.removeEventListener('abort', cancel)
    socket.terminate()
  }
}

async function handle(request: IncomingMessage, response: ServerResponse) {
  if (request.method === 'GET' && request.url === '/api/orders-range') {
    try {
      const range = await orderRange()
      response.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }).end(JSON.stringify(range))
    } catch (error) {
      response.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' })
        .end(JSON.stringify({ message: `Не удалось прочитать заказы из PostgreSQL: ${errorMessage(error)}` }))
    }
    return
  }

  const asset = assets.get(request.url ?? '')
  if (request.method === 'GET' && asset) {
    const [file, contentType] = asset
    const body = await readFile(new URL(file, import.meta.url))
    response.writeHead(200, { 'Content-Type': `${contentType}; charset=utf-8` }).end(body)
    return
  }

  const control = /^\/api\/run\/([a-f0-9-]{36})\/(pause|resume)$/.exec(request.url ?? '')
  if (request.method !== 'POST' || (request.url !== '/api/run' && !control)) {
    response.writeHead(404).end()
    return
  }
  if (request.headers['sec-fetch-site'] === 'cross-site' ||
      request.headers['content-type'] !== 'application/json') {
    response.writeHead(403).end()
    return
  }

  if (control) {
    const [, runId, action] = control
    let speed: unknown
    if (action === 'resume') {
      try {
        ({ speed } = await readJson(request))
        if (speed !== undefined) validateSpeed(speed)
      } catch (error) {
        response.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' })
          .end(JSON.stringify({ message: errorMessage(error) }))
        return
      }
    }
    const run = runs.get(runId)
    if (!run) {
      response.writeHead(404).end()
      return
    }
    const pause = action === 'pause'
    if (pause !== run.pauseRequested) {
      if (!pause && typeof speed === 'number') run.speed = speed
      run.pauseRequested = pause
      const previous = run.changed
      run.changed = new AbortController()
      previous.abort()
    }
    response.writeHead(204).end()
    return
  }

  const controller = new AbortController()
  response.once('close', () => controller.abort())
  let config
  try {
    config = await readConfig(request)
  } catch (error) {
    response.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' })
      .end(JSON.stringify({ message: errorMessage(error) }))
    return
  }

  if (controller.signal.aborted) return
  const runId = randomUUID()
  const run = { speed: config.speed, pauseRequested: false, changed: new AbortController() }
  runs.set(runId, run)
  response.writeHead(200, {
    'Content-Type': 'application/x-ndjson; charset=utf-8',
    'X-Replay-Run': runId,
    'Cache-Control': 'no-store',
  })
  response.flushHeaders()

  async function publish(event: ReplayUpdate) {
    controller.signal.throwIfAborted()
    if (!response.write(JSON.stringify(event) + '\n')) {
      await once(response, 'drain', { signal: controller.signal })
    }
  }

  try {
    await simulate(config, run, publish, controller.signal)
  } catch (error) {
    if (!controller.signal.aborted) response.write(JSON.stringify({ event: 'error', message: errorMessage(error) }) + '\n')
  } finally {
    runs.delete(runId)
    response.end()
  }
}

const port = Number(process.env.SIM_PORT ?? 8090)
createServer((request, response) => {
  handle(request, response).catch(() => {
    if (!response.headersSent) response.writeHead(500)
    response.end()
  })
}).listen(port, process.env.SIM_HOST ?? '127.0.0.1', () => {
  console.log(`Buddee Simulator: http://127.0.0.1:${port}`)
})
