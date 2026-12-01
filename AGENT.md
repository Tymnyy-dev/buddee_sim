# Стиль TypeScript

При написании и изменении TypeScript-кода в этом репозитории следуй [Google TypeScript Style Guide](https://google.github.io/styleguide/tsguide.html).

## Деплой симулятора на tymnyy.tw1.ru

Публичный адрес симулятора — [tymnyy.tw1.ru/sim/](https://tymnyy.tw1.ru/sim/).
Подключение по SSH — `ssh root@tymnyy.tw1.ru`. Каталог проекта на сервере —
`/opt/buddee/buddee_sim`. Nginx проксирует `/sim/` на `127.0.0.1:8090`.
Серверный каталог развёрнут из файлов без Git. Настройки и секреты хранятся
в серверных `.env` и `compose.override.yaml`. При обновлении приложения
оставляй эти файлы на месте.

Перед обновлением проверь сборку. Пересоздание контейнера прерывает активные
прогоны, включая фоновые. Из локального корня проекта передай файлы сборки в
отдельный каталог на сервере.

```bash
set -euo pipefail
node node_modules/typescript/bin/tsc
deploy_dir=$(ssh root@tymnyy.tw1.ru 'mktemp -d /opt/buddee/buddee-sim-deploy.XXXXXX')
tar -cf - .dockerignore Dockerfile package.json package-lock.json tsconfig.json import_data.py src |
  ssh root@tymnyy.tw1.ru "tar -xf - -C '$deploy_dir'"
printf '%s\n' "$deploy_dir"
```

На сервере подставь выведенный путь в `deploy_dir`, затем собери образ и обнови
только сервис `simulator`. Предыдущий образ и каталог `src` сохраняются для отката.

```bash
set -euo pipefail
deploy_dir=/opt/buddee/buddee-sim-deploy.XXXXXX  # Подставь путь из предыдущего шага.
cd /opt/buddee/buddee_sim
old_image=$(docker inspect --format '{{.Image}}' buddee_sim-simulator-1)
rollback_tag="buddee_sim-simulator:rollback-${old_image:7:12}"
docker image tag "$old_image" "$rollback_tag"
tar -cf "$deploy_dir/previous-build-files.tar" .dockerignore Dockerfile package.json package-lock.json tsconfig.json import_data.py
docker build -t buddee_sim-simulator:latest "$deploy_dir"
mv src "$deploy_dir/previous-src"
mv "$deploy_dir/src" src
cp "$deploy_dir"/{.dockerignore,Dockerfile,package.json,package-lock.json,tsconfig.json,import_data.py} .
docker compose up -d --no-deps --no-build simulator
docker compose --profile replay ps simulator postgres
docker compose logs --tail=20 simulator
```

Если сборка не может скачать системные зависимости, а зависимости и Dockerfile
совпадают с предыдущей версией, можно собрать образ на базе сохранённого
`$rollback_tag`. Скомпилируй свежий `dist/` и скопируй его в `/app/dist/`,
а `src/web/{index.html,login.html,style.css}` — в `/app/src/web/`. Пометь
результат как `buddee_sim-simulator:latest` и пересоздай сервис той же командой.

После обновления проверь публичный адрес. Без сессии он должен перенаправлять
на `/sim/login`, а после входа по ключу страница должна показывать диапазон
дат из PostgreSQL и опцию «Запустить в фоне». Для отката сервиса пометь
сохранённый образ командой `docker image tag "$rollback_tag" buddee_sim-simulator:latest`
и выполни `docker compose up -d --no-deps --no-build simulator`.
