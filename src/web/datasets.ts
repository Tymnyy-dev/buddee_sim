import {
  DATASET_FILES,
  UPLOAD_CHUNK_BYTES,
  validDatasetFiles,
  type Dataset,
} from './dataset_api.js';

// These controls are required by the dataset panel in index.html.
const select = document.querySelector<HTMLSelectElement>('#dataset')!;
const picker = document.querySelector<HTMLElement>('#dataset-picker')!;
const section = document.querySelector<HTMLDetailsElement>('#dataset-manager')!;
const form = document.querySelector<HTMLFormElement>('#dataset-upload')!;
const nameInput = document.querySelector<HTMLInputElement>('#dataset-name')!;
const fileInput = document.querySelector<HTMLInputElement>('#dataset-files')!;
const cancel = document.querySelector<HTMLButtonElement>('#dataset-cancel')!;
const submit = document.querySelector<HTMLButtonElement>('#dataset-submit')!;
const status = document.querySelector<HTMLElement>('#dataset-status')!;
const list = document.querySelector<HTMLUListElement>('#datasets')!;
const progress =
  document.querySelector<HTMLProgressElement>('#dataset-progress')!;
const STATES: Record<Dataset['state'], string> = {
  uploading: 'Загрузка CSV',
  importing: 'Импорт в PostgreSQL',
  ready: 'Готов',
  failed: 'Ошибка импорта',
  deleting: 'Удаляется',
};
let controller: AbortController | undefined;
let admin = false;
let current: Dataset[] = [];
let resume: Dataset | undefined;
let poll: number | undefined;

async function request(path = '', options?: RequestInit) {
  const response = await fetch('./api/datasets' + path, options);
  if (!response.ok) {
    const {message} = await response.json().catch(() => ({}));
    throw new Error(
      message ??
        (response.status === 401
          ? 'Сессия истекла. Войдите снова.'
          : `HTTP ${response.status}`),
    );
  }
  return response.status === 204 ? undefined : response.json();
}

function showError(error: unknown) {
  status.textContent = error instanceof Error ? error.message : String(error);
}

function action(
  row: HTMLLIElement,
  label: string,
  handle: () => void | Promise<void>,
) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'secondary';
  button.textContent = label;
  button.onclick = async () => {
    button.disabled = true;
    status.textContent = '';
    try {
      await handle();
    } catch (error) {
      showError(error);
    } finally {
      button.disabled = false;
    }
  };
  row.append(button);
}

function render() {
  const selected = select.value;
  select.replaceChildren(new Option('Текущая история', ''));
  for (const item of current.filter(dataset => dataset.state === 'ready')) {
    select.add(new Option(item.name, item.id));
  }
  select.value = Array.from(select.options).some(
    option => option.value === selected,
  )
    ? selected
    : '';
  if (select.value !== selected) {
    select.dispatchEvent(new Event('change'));
  }

  list.replaceChildren();
  for (const dataset of current) {
    const row = document.createElement('li');
    const label = document.createElement('strong');
    label.textContent = dataset.name;
    row.append(label, ` · ${STATES[dataset.state]} `);
    if (dataset.message) {
      const detail = document.createElement('small');
      detail.textContent = dataset.message;
      row.append(detail);
    }
    const complete = Object.values(dataset.files).every(
      file => file.uploaded === file.size,
    );
    if (admin && dataset.state === 'uploading' && !complete) {
      action(row, 'Продолжить загрузку', () => {
        if (controller) {
          return;
        }
        resume = dataset;
        nameInput.value = dataset.name;
        nameInput.readOnly = true;
        fileInput.value = '';
        status.textContent = 'Выберите те же CSV.';
        cancel.hidden = false;
        fileInput.focus();
      });
    }
    if (
      admin && complete &&
      (dataset.state === 'uploading' || dataset.state === 'failed')
    ) {
      action(
        row,
        dataset.state === 'failed' ? 'Повторить импорт' : 'Импортировать',
        () => beginImport(dataset.id),
      );
    }
    if (admin && dataset.state !== 'importing') {
      action(row, 'Удалить', async () => {
        if (!window.confirm(`Удалить набор «${dataset.name}»?`)) {
          return;
        }
        await request('/' + dataset.id, {method: 'DELETE'});
        if (resume?.id === dataset.id && !controller) {
          resetForm();
        }
        await refreshDatasets();
      });
    }
    list.append(row);
  }
}

/** Refreshes the dataset picker and polls while an import is running. */
export async function refreshDatasets() {
  window.clearTimeout(poll);
  const data: {enabled: boolean; admin?: boolean; datasets: Dataset[]} = await request();
  current = data.datasets;
  admin = data.admin === true;
  form.hidden = !admin;
  section.querySelector<HTMLElement>('#dataset-login')!.hidden = admin;
  section.hidden = !data.enabled;
  picker.hidden = !data.enabled;
  render();
  if (current.some(dataset => dataset.state === 'importing')) {
    poll = window.setTimeout(() => refreshDatasets().catch(showError), 2000);
  }
}

async function beginImport(id: string) {
  await request(`/${id}/import`, {method: 'POST'});
  await refreshDatasets();
}

function resetForm() {
  form.reset();
  resume = undefined;
  nameInput.readOnly = false;
  cancel.hidden = true;
}

cancel.onclick = () => {
  if (controller) {
    controller.abort();
  } else {
    resetForm();
  }
};

form.onsubmit = async event => {
  event.preventDefault();
  if (controller) {
    return;
  }
  const files = new Map(
    Array.from(fileInput.files ?? [], file => [file.name, file]),
  );
  if (!validDatasetFiles(Array.from(files.keys()))) {
    status.textContent = 'Выберите семь CSV полного набора или три CSV финального фрагмента.';
    return;
  }
  const manifest = Object.fromEntries(
    Array.from(files, ([name, file]) => [
      name,
      {size: file.size, modified: file.lastModified},
    ]),
  );
  const resumedDataset = resume;
  if (
    resumedDataset &&
    DATASET_FILES.some(
      file =>
        resumedDataset.files[file].size !== (manifest[file]?.size ?? 0) ||
        resumedDataset.files[file].modified !== (manifest[file]?.modified ?? 0),
    )
  ) {
    status.textContent =
      'Файлы отличаются от тех, с которыми началась загрузка.';
    return;
  }

  controller = new AbortController();
  const {signal} = controller;
  fileInput.disabled = true;
  submit.disabled = true;
  nameInput.readOnly = true;
  cancel.hidden = false;
  progress.hidden = false;
  progress.max = [...files.values()].reduce((sum, file) => sum + file.size, 0);
  status.textContent = 'Загрузка CSV…';
  try {
    let dataset: Dataset =
      resume ??
      (await request('', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: nameInput.value, files: manifest}),
        signal,
      }));
    resume = dataset;
    for (const file of DATASET_FILES) {
      let failures = 0;
      const blob = files.get(file);
      if (!blob) continue;
      while (dataset.files[file].uploaded < blob.size) {
        const offset = dataset.files[file].uploaded;
        progress.value = Object.values(dataset.files).reduce(
          (sum, entry) => sum + entry.uploaded,
          0,
        );
        status.textContent = `Загрузка ${file}…`;
        try {
          const result = await request(`/${dataset.id}/${file}`, {
            method: 'PUT',
            headers: {'Upload-Offset': String(offset)},
            body: blob.slice(offset, offset + UPLOAD_CHUNK_BYTES),
            signal,
          });
          dataset.files[file].uploaded = result.uploaded;
          failures = 0;
        } catch (error) {
          if (signal.aborted || ++failures > 2) {
            throw error;
          }
          const data: {datasets: Dataset[]} = await request('', {signal});
          const updated = data.datasets.find(item => item.id === dataset.id);
          if (!updated || updated.state !== 'uploading') {
            throw error;
          }
          resume = updated;
          dataset = updated;
        }
      }
    }
    progress.value = progress.max;
    resetForm();
    status.textContent = '';
    await beginImport(dataset.id);
  } catch (error) {
    if (signal.aborted) {
      status.textContent = 'Передача остановлена. Загрузку можно продолжить.';
    } else {
      showError(error);
    }
    await refreshDatasets().catch(() => {
      // Keep the transfer error visible if refreshing the list also fails.
    });
  } finally {
    controller = undefined;
    fileInput.disabled = false;
    submit.disabled = false;
    progress.hidden = true;
    nameInput.readOnly = Boolean(resume);
    cancel.hidden = !resume;
    cancel.textContent = resume ? 'Сбросить выбор' : 'Прервать загрузку';
  }
};

submit.addEventListener('click', () => {
  cancel.textContent = 'Прервать загрузку';
});
