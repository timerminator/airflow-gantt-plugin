# QWEN.md — контекст проекта airflow-gantt-plugin

## Обзор проекта

Плагин для **Apache Airflow 2.10.x** (Flask-AppBuilder UI), добавляющий в меню **Browse → Gantt** две страницы:

1. `/gantt/?date=YYYY-MM-DD` — лента DAG-ранов за выбранный день: одна строка на ран, 24-часовая шкала, зум 1×/4×/12×/24×, линия «сейчас», тултипы. Рассчитана на плотные дни (~50–100 ранов): вертикальная прокрутка внутри карточки, закреплённая шкала.
2. `/gantt/run/?dag_id=…&run_id=…&date=…` — детальная страница запуска: диаграмма Ганта задач в окне старта–окончания самого запуска.

Репозиторий содержит сам плагин, локальный стенд (Docker Compose: Airflow 2.10.5 + PostgreSQL 13 + LocalExecutor), демо-DAG, unit-тесты без БД, скрипты браузерной проверки (Playwright) и скриншоты. Плагин **только читает** метаданные Airflow (DagRun/TaskInstance), своих таблиц и изменяющих эндпоинтов нет. С Airflow 3.x не совместим/не тестировался.

Язык проекта — русский: README, UI-строки, docstring-и скриптов и логи проверок. Документацию и пользовательские строки вести по-русски.

## Структура

```text
plugins/
  gantt_plugin.py                  # весь backend (~1000 строк): модель, запросы, blueprint, маршруты
  gantt_plugin_assets/
    templates/gantt_plugin.html    # главная страница (лента ранов)
    templates/gantt_run.html       # детальная страница запуска
    static/gantt.css               # стили, scoped под .gantt-page
    static/gantt.js                # тултипы, зум, window.__ganttDebug
dags/
  gantt_demo_etl.py                # последовательный ETL, ~2,5 мин, 4 задачи
  gantt_demo_ml.py                 # параллельные ветки, ~3,5 мин, 6 задач
  gantt_demo_failing.py            # падение risky_check + upstream_failed, ~1 мин
  gantt_demo_many.py               # мини-DAG (3 задачи) для примера «50 ранов за день»
tests/
  test_gantt_plugin.py             # 60 unit-тестов, без БД (SimpleNamespace-дублёры)
scripts/
  verify_ui.py                     # сквозная проверка UI в браузере (Playwright, ~120 утверждений)
  preview_many_runs.py             # предпросмотр 100 ранов клонированием строк в DOM (БД не трогает)
  seed_demo_runs.py                # засев 50 синтетических ранов напрямую в метабазу Airflow
docs/
  screenshots/                     # скриншоты (перезаписываются скриптами проверки)
  ui-check.log, ui-many-runs.log   # выводы последних прогонов проверок
docker-compose.yaml                # стенд: postgres, airflow-init, webserver, scheduler, airflow-cli
.env / .env.example                # локальные настройки (таймзона, порт, админ)
logs/, config/                     # runtime-каталоги Airflow (монтируются в контейнеры)
```

## Запуск стенда

```powershell
Copy-Item .env.example .env        # при необходимости отредактировать (AIRFLOW_TIMEZONE и др.)
docker compose up -d
docker compose ps                  # дождаться healthy
```

- UI: <http://localhost:8080>, вход `airflow` / `airflow` (или значения из `.env`), страница плагина: `/gantt/`.
- В репозитории `.env` уже задан `AIRFLOW_TIMEZONE=Asia/Yekaterinburg` (в `.env.example` — UTC).
- Остановка: `docker compose down` (сохранить БД) / `docker compose down -v` (чистый старт).
- Каталоги `tests/` и `scripts/` смонтированы в контейнеры **read-only**.

Ключевые переменные `.env`: `AIRFLOW_TIMEZONE` (пробрасывается в `AIRFLOW__CORE__DEFAULT_TIMEZONE` и `AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE`), `AIRFLOW_WEBSERVER_PORT`, `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`, `AIRFLOW_UID`, `AIRFLOW_PROJ_DIR`.

## Тесты и проверки

```powershell
# Unit-тесты (60, без БД) — внутри контейнера Airflow:
docker compose exec -T -e PYTHONIOENCODING=utf-8 airflow-scheduler python -m unittest discover -s tests -v

# Сквозная проверка UI (нужен pip install playwright; браузер Edge/Chrome):
python scripts/verify_ui.py --expected-runs 4
#   флаги: --base-url --timezone --empty-date --expected-runs/--min-runs
#          --channel chrome|msedge|"" --headed --json --screenshots <папка>

# Предпросмотр ленты на 100 ранах (клонирование DOM, БД не меняется):
python scripts/preview_many_runs.py

# Засев демо-дня на 50 ранов (пишет в метабазу, задачи не выполняются):
docker compose exec -T airflow-scheduler python /opt/airflow/scripts/seed_demo_runs.py --replace
docker compose exec -T airflow-scheduler python /opt/airflow/scripts/seed_demo_runs.py --date 2026-12-26 --replace --count 50
```

- `seed_demo_runs.py --replace` удаляет только демо-раны (`dag_id` с префиксом `gantt_demo_`), стартующие в целевую дату, затем вставляет 50 новых (47 × `gantt_demo_many` + по одному ETL/ML/failing).
- Ручной запуск демо-DAG: `docker compose exec -T airflow-scheduler airflow dags trigger <dag_id>` (DAG создаются активными, `is_paused_upon_creation=False`).
- Проверки UI перезаписывают скриншоты в `docs/screenshots/`; логи последних прогонов — `docs/ui-check.log`, `docs/ui-many-runs.log`.
- Известный шум в браузерных проверках: `main.js` самого Airflow 2.10.5 бросает `Cannot set properties of undefined (setting 'autocomplete')` — не ошибка плагина; ожидаемы также сетевые 404 от намеренных проверок несуществующих ранов.

## Разработка

- **После правки `plugins/gantt_plugin.py` — `docker compose restart airflow-webserver`** (gunicorn не подхватывает изменения Python-кода). Шаблоны/статика читаются с диска.
- Установка в существующий Airflow 2.10.x: скопировать `gantt_plugin.py` и папку `gantt_plugin_assets/` в `$AIRFLOW_HOME/plugins/`, перезапустить webserver.
- Python 3.9+ на хосте нужен только для Playwright-скриптов; сам плагин исполняется в контейнере (Python 3.12).

## Конвенции и архитектура (важно при изменениях)

### Backend (`plugins/gantt_plugin.py`)

- Весь backend в одном файле: dataclass-модель (`GanttRun`, `GanttTask`, `GanttBar`), чистые функции сборки (`build_gantt_data`, `build_run_detail`, `build_ticks`, `build_run_ticks`), Flask-blueprint `gantt` и класс `GanttPlugin(AirflowPlugin)`. Логику держать отделённой от Flask — её покрывают unit-тесты без БД.
- **Таймзоны**: границы дня считаются в локальной TZ Airflow (`[core] default_timezone`, через `pendulum`), все вычисления интервалов — в UTC, отображение — в локальной TZ. Главная выборка: `DagRun` с непустым `start_date` в полуинтервале `[локальная полночь, следующая полночь)` в UTC.
- Маршруты защищены `@has_access_view()`; детальный маршрут: `404` без параметров/для несуществующего запуска, `503` при недоступной БД.
- Шаблоны наследуют `airflow/main.html`; в контекст обязательно передавать `appbuilder` из `current_app` (иначе базовый шаблон падает с `UndefinedError`).
- Статика отдаётся через `url_for('gantt.static', filename=…)`, без внешних CDN.
- Неизвестные статусы маппятся в нейтральный `unknown`, но исходное имя сохраняется в текстах (`_STATE_CSS` / `_STATE_COLORS` / `_LEGEND_ORDER`).

### Frontend (шаблоны, CSS, JS)

- Стили scoped под `.gantt-page`; Bootstrap 3 / Font Awesome из Airflow 2.10; отдельных dark-стилей нет (тёмная тема Airflow применяется глобальным CSS-фильтром).
- Тултипы: данные в `data-tip` как JSON (`tojson | forceescape`), DOM строится через `textContent` — **никакого `innerHTML`** (XSS).
- Зум — CSS-ширина диаграммы + прокрутка контейнера; для автопроверок есть `window.__ganttDebug.getZoom()` / `applyZoom(n)` — не ломать этот интерфейс.
- Шапка главной компактная (≤ 100 px при 1600 px): легенда слева от блока даты, подпись «Дата построения диаграммы» над контролами даты, дата и масштаб в одной строке; адаптивные переносы проверяются `verify_ui.py` на ширинах 1440…768 px.

### Тесты

- `unittest`, без БД: строки DagRun/TaskInstance заменяются `SimpleNamespace`-дублёрами; статусы имитируются Enum с `.value` (как строковые enum Airflow). Фиксированные `DAY`/`NOW` в тестах; таймзоны — Asia/Yekaterinburg и America/New_York (DST).
- Тесты сами добавляют `plugins/` в `sys.path` и импортируют `gantt_plugin as gp`; запускать внутри контейнера (см. команду выше).
- Новая логика backend покрывается unit-тестами; изменения вёрстки/поведения UI проверяются `verify_ui.py` (при изменении поведения — обновлять и его утверждения).

### Прочее

- Полосы: `left`/`width` в процентах окна; мгновенные события (`start == end`) — точка; выход за окно обрезается, полная длительность остаётся в тултипе; `MIN_BAR_SIDE_PCT` сохраняет видимость крошечных полос у краёв.
- Страницы не автообновляются; выполняющийся ран — анимированная штрихованная полоса.
- Known limitation: в дни перевода часов тики шкалы (равномерные 2 ч) могут слегка расходиться с полосами (фактическая длительность суток).