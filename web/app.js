const form = document.querySelector('#config')
const settings = document.querySelector('#settings')
const speedSettings = document.querySelector('#speed-settings')
const speed = form.elements.speed
const start = document.querySelector('#start')
const range = document.querySelector('#range')
const pause = document.querySelector('#pause')
const stop = document.querySelector('#stop')
const journal = document.querySelector('#journal')
const status = document.querySelector('#status')
const empty = document.querySelector('#empty')
const counters = Object.fromEntries(['sent', 'accepted', 'assigned', 'rejected', 'activeShifts'].map(id =>
  [id, document.getElementById(id)]))
const labels = {
  connection: 'WS', send: 'Команда', ack: 'Ответ', rejected: 'Отклонён',
  shiftStart: 'Начало смены', shiftEnd: 'Конец смены',
  respond: 'Отклик водителя', assigned: 'Назначен', actionRejected: 'Отказ бэкенда', complete: 'Поездка завершена',
  paused: 'Пауза', resumed: 'Продолжение', cancel: 'Заказ отменён', done: 'Итог', error: 'Ошибка', stop: 'Стоп',
}
let run

function setStatus(message, state = '') {
  status.textContent = message
  status.dataset.state = state
}

function append({ event, message, time: sourceTime }) {
  const follow = journal.scrollHeight - journal.scrollTop - journal.clientHeight < 24
  const line = document.createElement('li')
  const time = document.createElement('time')
  const label = document.createElement('strong')
  time.textContent = sourceTime?.replace('T', ' ') ?? new Date().toLocaleTimeString('ru-RU')
  label.textContent = labels[event]
  line.dataset.event = event
  line.append(time, '  ', label, '  ', message)
  empty.hidden = true
  journal.append(line)
  if (journal.childElementCount > 500) journal.firstElementChild.remove()
  if (follow) journal.scrollTop = journal.scrollHeight
}

form.addEventListener('submit', async event => {
  event.preventDefault()
  if (run) {
    if (run.paused) await controlRun('resume', start)
    return
  }
  const fields = new FormData(form)
  const from = fields.get('from')
  const config = {
    endpoint: fields.get('endpoint').trim(),
    from: from.length === 16 ? from + ':00' : from,
    speed: speed.valueAsNumber,
    excludeDrivers: fields.get('excludeDrivers') ?? '',
  }
  const controller = new AbortController()
  run = { controller }
  const { signal } = controller
  settings.disabled = true
  speedSettings.disabled = true
  start.disabled = true
  stop.hidden = true
  journal.replaceChildren()
  empty.hidden = false
  for (const counter of Object.values(counters)) counter.textContent = '0'
  setStatus('Выполняется')

  try {
    const response = await fetch('/api/run', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(config),
      signal,
    })
    if (!response.ok) {
      const payload = await response.json().catch(() => ({}))
      throw new Error(payload.message ?? `HTTP ${response.status}`)
    }

    run.id = response.headers.get('X-Replay-Run')
    pause.disabled = !run.id
    let pending = ''
    let finished = false
    for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
      const lines = (pending + chunk).split('\n')
      pending = lines.pop()
      for (const line of lines) {
        const update = JSON.parse(line)
        append(update)
        for (const [field, counter] of Object.entries(counters)) {
          if (Number.isInteger(update[field])) counter.textContent = update[field]
        }
        if (update.event === 'paused' || update.event === 'resumed') {
          run.paused = update.event === 'paused'
          speedSettings.disabled = !run.paused
          if (update.event === 'resumed' && update.speed !== undefined) speed.value = update.speed
          start.textContent = run.paused ? 'Продолжить' : 'Запустить'
          start.disabled = !run.paused
          pause.disabled = run.paused
          stop.hidden = !run.paused
          setStatus(run.paused ? `Пауза · ${update.time.replace('T', ' ')}` : 'Выполняется')
        }
        if (update.event === 'done' || update.event === 'error') {
          finished = true
          setStatus(update.event === 'done' ? 'Завершено' : 'Ошибка', update.event)
        }
      }
    }
    if (!finished) throw new Error('Поток событий прервался')
  } catch (error) {
    if (signal.aborted) {
      setStatus('Остановлено')
      append({ event: 'stop', message: 'Запуск остановлен. Созданные заказы остались на бэкенде.' })
    } else {
      setStatus('Ошибка', 'error')
      append({ event: 'error', message: error.message })
    }
  } finally {
    run = undefined
    start.textContent = 'Запустить'
    pause.disabled = true
    settings.disabled = false
    speedSettings.disabled = false
    start.disabled = false
    stop.hidden = true
  }
})

async function controlRun(action, button) {
  const current = run
  if (!current?.id || button.disabled) return
  button.disabled = true
  const resume = action === 'resume'
  const body = resume ? JSON.stringify({ speed: speed.valueAsNumber }) : undefined
  if (resume) speedSettings.disabled = true
  try {
    const response = await fetch(`/api/run/${current.id}/${action}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      signal: current.controller.signal,
      body,
    })
    if (!response.ok) {
      const payload = await response.json().catch(() => ({}))
      throw new Error(payload.message ?? `HTTP ${response.status}`)
    }
  } catch (error) {
    if (current !== run || current.controller.signal.aborted) return
    append({ event: 'error', message: error.message })
    button.disabled = false
    if (resume) speedSettings.disabled = false
  }
}

pause.addEventListener('click', () => controlRun('pause', pause))
stop.addEventListener('click', () => run?.controller.abort())

async function loadRange() {
  try {
    const response = await fetch('/api/orders-range')
    const data = await response.json()
    if (!response.ok) throw new Error(data.message ?? `HTTP ${response.status}`)
    if (!data.first) {
      range.textContent = 'В PostgreSQL пока нет заказов.'
      setStatus('Нет данных')
      return
    }
    form.elements.endpoint.value = data.endpoint
    form.elements.endpoint.readOnly = data.replayDrivers
    form.elements.excludeDrivers.disabled = !data.replayDrivers
    if (!data.replayDrivers) {
      document.querySelector('#exclude-drivers-hint').textContent =
        'Назначения выключены. Задайте одинаковый REPLAY_DRIVER_KEY в обоих Compose-проектах.'
    }
    form.elements.from.value = data.first
    range.textContent = `Данные с ${data.first.replace('T', ' ')} по ${data.last.replace('T', ' ')}. Используется время из базы.`
    settings.disabled = false
    speedSettings.disabled = false
    start.disabled = false
    setStatus('Готово к запуску')
  } catch (error) {
    range.textContent = error.message
    setStatus('Ошибка загрузки', 'error')
  }
}

loadRange()
