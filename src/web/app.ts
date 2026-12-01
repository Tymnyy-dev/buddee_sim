import {refreshDatasets} from './datasets.js';
import type {Counter, OrdersRange, ReplayUpdate} from '../replay_api.js';

function element<T extends HTMLElement>(selector: string): T {
  const match = document.querySelector<T>(selector);
  if (!match) {
    throw new Error(`Элемент ${selector} не найден`);
  }
  return match;
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

interface Run {
  controller: AbortController;
  id?: string | null;
  paused?: boolean;
}

const form = element<HTMLFormElement>('#config');
const dataset = element<HTMLSelectElement>('#dataset');
const settings = element<HTMLFieldSetElement>('#settings');
const speedSettings = element<HTMLFieldSetElement>('#speed-settings');
const speed = element<HTMLInputElement>('#config [name="speed"]');
const endpoint = element<HTMLInputElement>('#config [name="endpoint"]');
const fromInput = element<HTMLInputElement>('#config [name="from"]');
const excludeDrivers = element<HTMLTextAreaElement>(
  '#config [name="excludeDrivers"]',
);
const start = element<HTMLButtonElement>('#start');
const range = element('#range');
const pause = element<HTMLButtonElement>('#pause');
const stop = element<HTMLButtonElement>('#stop');
const journal = element('#journal');
const status = element('#status');
const empty = element('#empty');
const COUNTER_NAMES: Counter[] = [
  'sent',
  'accepted',
  'assigned',
  'rejected',
  'activeShifts',
];
const counters = new Map(
  COUNTER_NAMES.map(name => [name, element(`#${name}`)]),
);
const LABELS: Record<ReplayUpdate['event'], string> = {
  connection: 'WS',
  send: 'Команда',
  ack: 'Ответ',
  rejected: 'Отклонён',
  shiftStart: 'Начало смены',
  shiftEnd: 'Конец смены',
  respond: 'Отклик водителя',
  assigned: 'Назначен',
  actionRejected: 'Отказ бэкенда',
  complete: 'Поездка завершена',
  paused: 'Пауза',
  resumed: 'Продолжение',
  cancel: 'Заказ отменён',
  done: 'Итог',
  error: 'Ошибка',
  stop: 'Стоп',
};
let run: Run | undefined;

function setStatus(message: string, state = '') {
  status.textContent = message;
  status.dataset.state = state;
}

function append({event, message, time: sourceTime}: ReplayUpdate) {
  const follow =
    journal.scrollHeight - journal.scrollTop - journal.clientHeight < 24;
  const line = document.createElement('li');
  const time = document.createElement('time');
  const label = document.createElement('strong');
  time.textContent =
    sourceTime?.replace('T', ' ') ?? new Date().toLocaleTimeString('ru-RU');
  label.textContent = LABELS[event];
  line.dataset.event = event;
  line.append(time, '  ', label, '  ', message);
  empty.hidden = true;
  journal.append(line);
  if (journal.childElementCount > 500) {
    journal.firstElementChild?.remove();
  }
  if (follow) {
    journal.scrollTop = journal.scrollHeight;
  }
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  if (run) {
    if (run.paused) {
      await controlRun('resume', start);
    }
    return;
  }
  const from = fromInput.value;
  const config = {
    endpoint: endpoint.value.trim(),
    dataset: dataset.value,
    from: from.length === 16 ? from + ':00' : from,
    speed: speed.valueAsNumber,
    excludeDrivers: excludeDrivers.disabled ? '' : excludeDrivers.value,
  };
  const controller = new AbortController();
  const current: Run = {controller};
  run = current;
  const {signal} = controller;
  dataset.disabled = true;
  settings.disabled = true;
  speedSettings.disabled = true;
  start.disabled = true;
  stop.hidden = true;
  journal.replaceChildren();
  empty.hidden = false;
  for (const counter of counters.values()) {
    counter.textContent = '0';
  }
  setStatus('Выполняется');

  try {
    const response = await fetch('./api/run', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(config),
      signal,
    });
    if (!response.ok) {
      throw await responseError(response);
    }

    current.id = response.headers.get('X-Replay-Run');
    pause.disabled = !current.id;
    if (!response.body) {
      throw new Error('Поток событий прервался');
    }
    let pending = '';
    let finished = false;
    for await (const chunk of response.body.pipeThrough(
      new TextDecoderStream(),
    )) {
      const lines = (pending + chunk).split('\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        const update: ReplayUpdate = JSON.parse(line);
        append(update);
        for (const [field, counter] of counters) {
          if (Number.isInteger(update[field])) {
            counter.textContent = String(update[field]);
          }
        }
        if (update.event === 'paused' || update.event === 'resumed') {
          current.paused = update.event === 'paused';
          speedSettings.disabled = !current.paused;
          if (update.event === 'resumed' && update.speed !== undefined) {
            speed.value = String(update.speed);
          }
          start.textContent = current.paused ? 'Продолжить' : 'Запустить';
          start.disabled = !current.paused;
          pause.disabled = current.paused;
          stop.hidden = !current.paused;
          setStatus(
            current.paused
              ? `Пауза · ${update.time.replace('T', ' ')}`
              : 'Выполняется',
          );
        }
        if (update.event === 'done' || update.event === 'error') {
          finished = true;
          setStatus(
            update.event === 'done' ? 'Завершено' : 'Ошибка',
            update.event,
          );
        }
      }
    }
    if (!finished) {
      throw new Error('Поток событий прервался');
    }
  } catch (error) {
    if (signal.aborted) {
      setStatus('Остановлено');
      append({
        event: 'stop',
        message: 'Запуск остановлен. Созданные заказы остались на бэкенде.',
      });
    } else {
      setStatus('Ошибка', 'error');
      append({event: 'error', message: errorMessage(error)});
    }
  } finally {
    run = undefined;
    start.textContent = 'Запустить';
    pause.disabled = true;
    dataset.disabled = false;
    if (config.dataset !== dataset.value) {
      void loadRange();
    } else {
      settings.disabled = false;
      speedSettings.disabled = false;
      start.disabled = false;
    }
    stop.hidden = true;
  }
});

async function controlRun(
  action: 'pause' | 'resume',
  button: HTMLButtonElement,
) {
  const current = run;
  if (!current?.id || button.disabled) {
    return;
  }
  button.disabled = true;
  const resume = action === 'resume';
  const body = resume
    ? JSON.stringify({speed: speed.valueAsNumber})
    : undefined;
  if (resume) {
    speedSettings.disabled = true;
  }
  try {
    const response = await fetch(`./api/run/${current.id}/${action}`, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      signal: current.controller.signal,
      body,
    });
    if (!response.ok) {
      throw await responseError(response);
    }
  } catch (error) {
    if (current !== run || current.controller.signal.aborted) {
      return;
    }
    append({event: 'error', message: errorMessage(error)});
    button.disabled = false;
    if (resume) {
      speedSettings.disabled = false;
    }
  }
}

pause.addEventListener('click', () => controlRun('pause', pause));
stop.addEventListener('click', () => run?.controller.abort());

async function responseError(response: Response) {
  const payload: {message?: string} = await response.json().catch(() => ({}));
  return new Error(payload.message ?? `HTTP ${response.status}`);
}

let rangeRequest: AbortController | undefined;
async function loadRange() {
  rangeRequest?.abort();
  rangeRequest = new AbortController();
  const {signal} = rangeRequest;
  start.disabled = true;
  speedSettings.disabled = true;
  settings.disabled = true;
  range.textContent = 'Читаем диапазон дат из PostgreSQL…';
  const query = dataset.value
    ? '?' + new URLSearchParams({dataset: dataset.value})
    : '';
  try {
    const response = await fetch('./api/orders-range' + query, {signal});
    if (!response.ok) {
      throw await responseError(response);
    }
    const data: OrdersRange = await response.json();
    if (signal.aborted) {
      return;
    }
    if (data.first === null) {
      range.textContent = 'В PostgreSQL пока нет заказов.';
      setStatus('Нет данных');
      return;
    }
    endpoint.value = data.endpoint;
    endpoint.readOnly = data.replayDrivers;
    excludeDrivers.disabled = !data.replayDrivers;
    if (!data.replayDrivers) {
      element('#exclude-drivers-hint').textContent =
        'Назначения выключены. Задайте одинаковый REPLAY_DRIVER_KEY в обоих Compose-проектах.';
    }
    fromInput.min = dataset.value ? data.first : '';
    fromInput.max = dataset.value ? data.last : '';
    fromInput.value = data.first;
    range.textContent = `Данные с ${data.first.replace('T', ' ')} по ${data.last.replace('T', ' ')}. Используется время из базы.`;
    settings.disabled = false;
    speedSettings.disabled = false;
    start.disabled = false;
    setStatus('Готово к запуску');
  } catch (error) {
    if (signal.aborted) {
      return;
    }
    range.textContent = errorMessage(error);
    setStatus('Ошибка загрузки', 'error');
  }
}

dataset.addEventListener('change', () => {
  if (!run) {
    void loadRange();
  }
});
void refreshDatasets().catch(error => {
  const section = element('#dataset-manager');
  section.hidden = false;
  element('#dataset-status').textContent = errorMessage(error);
});
void loadRange();
