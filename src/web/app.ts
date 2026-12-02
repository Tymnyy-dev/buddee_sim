import {refreshDatasets} from './datasets.js';
import type {
  BackgroundReplay,
  Counter,
  ReplayShift,
  ReplayUpdate,
} from '../replay_api.js';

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
  background?: boolean;
}

const form = element<HTMLFormElement>('#config');
const dataset = element<HTMLSelectElement>('#dataset');
const settings = element<HTMLFieldSetElement>('#settings');
const speedSettings = element<HTMLFieldSetElement>('#speed-settings');
const speed = element<HTMLInputElement>('#config [name="speed"]');
const driver = element<HTMLInputElement>('[name="driverId"]');
const shift = element<HTMLSelectElement>('[name="shiftId"]');
const BACKGROUND_RUN_KEY = location.pathname + ':buddee-background-run';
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
  'activeShifts',
];
const counters = new Map(
  COUNTER_NAMES.map(name => [name, element(`#${name}`)]),
);
const RESULTS = {
  stop: 'Остановлено',
  done: 'Завершено',
  error: 'Ошибка',
};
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
  if (status.textContent !== message) {
    status.textContent = message;
  }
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

function beginRun(current: Run) {
  run = current;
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
}

function finishRun(reloadRange: boolean) {
  run = undefined;
  start.textContent = 'Подготовить смену';
  pause.disabled = true;
  stop.hidden = true;
  stop.disabled = false;
  dataset.disabled = false;
  if (reloadRange) {
    void loadRange(true);
  } else {
    settings.disabled = false;
    speedSettings.disabled = false;
    start.disabled = false;
  }
}

async function watchBackground(current: Run) {
  const {signal} = current.controller;
  let cursor = 0;
  while (!signal.aborted) {
    try {
      const response = await fetch(
        `./api/run/${current.id}?cursor=${cursor}`, {signal},
      );
      if (response.status === 404) {
        throw await responseError(response);
      }
      if (!response.ok) {
        setStatus('Связь с симулятором прервана', 'error');
      } else {
        const snapshot: BackgroundReplay = await response.json();
        for (const update of snapshot.events) {
          append(update);
        }
        cursor = snapshot.offset + snapshot.events.length;
        for (const [field, counter] of counters) {
          counter.textContent = String(snapshot.counters[field] ?? 0);
        }
        if (snapshot.result) {
          setStatus(RESULTS[snapshot.result], snapshot.result);
          return;
        }
        const paused = snapshot.pausedAt !== undefined;
        if (current.paused !== paused) {
          current.paused = paused;
          speed.value = String(snapshot.speed);
          speedSettings.disabled = !paused;
          start.textContent = paused ? 'Продолжить' : 'Подготовить смену';
          start.disabled = !paused;
          pause.disabled = paused;
        }
        stop.hidden = false;
        setStatus(
          snapshot.pausedAt === undefined
            ? 'Выполняется в фоне'
            : `Пауза · ${snapshot.pausedAt.replace('T', ' ')}`,
        );
      }
    } catch (error) {
      if (!(error instanceof TypeError)) {
        throw error;
      }
      setStatus('Связь с симулятором прервана', 'error');
    }
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
}

let prepareWait: AbortController | undefined;
form.addEventListener('submit', async event => {
  event.preventDefault();
  if (run) {
    if (run.paused) await controlRun('resume', start);
    return;
  }
  start.disabled = true;
  try {
    const response = await fetch('./api/prepare', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        dataset: dataset.value, driverId: driver.value.trim(),
        shiftId: shift.value, speed: speed.valueAsNumber,
      }),
    });
    if (!response.ok) throw await responseError(response);
    const {id}: {id: string} = await response.json();
    prepareWait?.abort();
    const controller = new AbortController();
    prepareWait = controller;
    const {signal} = controller;
    setStatus('Смена подготовлена. Ожидаем запуска из Buddee Web.');
    start.disabled = false;
    while (!signal.aborted) {
      await new Promise(resolve => setTimeout(resolve, 1000));
      if (signal.aborted) return;
      const state = await fetch('./api/prepare?' + new URLSearchParams({id}), {signal});
      if (!state.ok) throw await responseError(state);
      const {runId}: {runId?: string} = await state.json();
      if (signal.aborted) return;
      if (runId) {
        localStorage.setItem(BACKGROUND_RUN_KEY, runId);
        await restoreBackground(runId);
        return;
      }
    }
  } catch (error) {
    if (error instanceof DOMException && error.name === 'AbortError') return;
    setStatus(errorMessage(error), 'error');
    if (!run) start.disabled = false;
  }
});

async function controlRun(
  action: 'pause' | 'resume' | 'stop',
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
stop.addEventListener('click', () => {
  if (run?.background) {
    void controlRun('stop', stop);
  } else {
    run?.controller.abort();
  }
});

function forgetBackground(current: Run) {
  if (current.background && current.id === localStorage.getItem(BACKGROUND_RUN_KEY)) {
    localStorage.removeItem(BACKGROUND_RUN_KEY);
  }
}

async function restoreBackground(id: string) {
  const current: Run = {controller: new AbortController(), id, background: true};
  beginRun(current);
  try {
    await watchBackground(current);
  } catch (error) {
    setStatus('Ошибка', 'error');
    append({event: 'error', message: errorMessage(error)});
  } finally {
    forgetBackground(current);
    finishRun(true);
  }
}

async function responseError(response: Response) {
  const payload: {message?: string} = await response.json().catch(() => ({}));
  return new Error(payload.message ?? `HTTP ${response.status}`);
}

let rangeRequest: AbortController | undefined;
async function loadRange(preserveStatus = false) {
  rangeRequest?.abort();
  rangeRequest = new AbortController();
  const {signal} = rangeRequest;
  const previous = shift.value;
  shift.replaceChildren();
  start.disabled = true;
  speedSettings.disabled = true;
  settings.disabled = false;
  const driverId = driver.value.trim();
  if (!/^\d{1,19}$/.test(driverId)) {
    range.textContent = 'Введите ID водителя.';
    return;
  }

  range.textContent = 'Загружаем смены водителя…';
  const query = new URLSearchParams({driverId, dataset: dataset.value});
  try {
    const response = await fetch('./api/shifts?' + query, {signal});
    if (!response.ok) throw await responseError(response);
    const data: {shifts: ReplayShift[]; replayEnabled: boolean} = await response.json();
    if (signal.aborted) return;
    if (!data.replayEnabled) {
      range.textContent = 'Для запуска задайте REPLAY_DRIVER_KEY в обоих проектах.';
      return;
    }
    for (const {id, start, end} of data.shifts) {
      shift.add(new Option(`${start.replace('T', ' ')} — ${end.replace('T', ' ')}`, id));
    }
    if (data.shifts.some(item => item.id === previous)) shift.value = previous;
    if (!data.shifts.length) {
      range.textContent = 'Нет смен с началом 15 декабря 2025 года или позже.';
      return;
    }
    range.textContent = 'Время из исходных CSV.';
    speedSettings.disabled = false;
    start.disabled = false;
    if (!preserveStatus) setStatus('Готово к запуску');
  } catch (error) {
    if (signal.aborted) return;
    range.textContent = errorMessage(error);
    setStatus('Ошибка загрузки', 'error');
  }
}

let driverChange: ReturnType<typeof setTimeout> | undefined;
driver.addEventListener('input', () => {
  if (run) return;
  rangeRequest?.abort();
  start.disabled = true;
  clearTimeout(driverChange);
  driverChange = setTimeout(() => void loadRange(), 250);
});
dataset.addEventListener('change', () => {
  if (!run) void loadRange();
});
void refreshDatasets().catch(error => {
  const section = element('#dataset-manager');
  section.hidden = false;
  element('#dataset-status').textContent = errorMessage(error);
});
const backgroundId = localStorage.getItem(BACKGROUND_RUN_KEY);
if (backgroundId) {
  void restoreBackground(backgroundId);
} else {
  void loadRange();
}
