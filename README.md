# ДЗ-2

В [ДЗ-1](https://github.com/takumi19/de-hw) ноутбук загружал землетрясения USGS в postgres. В дз2 тоже используется usgs, формат GeoJSON и postgresql. Ноутбук заменён Airflow дагом, а вход зафиксирован в [sample_data](sample_data), чтобы воспроизводимо показать повтор, уточнение магнитуды и опоздавшую запись.

Исходный формат описан в [документации USGS](https://earthquake.usgs.gov/fdsnws/event/1/). Пакеты — учебные GeoJSON-файлы на основе событий из дз-1. Времена обновлений, учебные уточнения и ошибки добавлены для демонстрации. При запуске DAG сеть для получения данных не нужна.

## Архитектура

```mermaid
flowchart LR
    A["Фиксированный пакет GeoJSON"] -->|"extract"| B["STG · исходный пакет"]
    B -->|"validate"| C["Проверки качества"]
    C -->|"merge_ods"| D["ODS · изменения из источника"]
    D --> E["ODS · история SCD2"]
    E --> F["ODS · текущее состояние"]
```

DAG `usgs_earthquakes` запускается вручную. Задачи передают через XCom только `batch_id`. Операции записи повторяются один раз при временном сбое. Отклонённый по качеству вход завершает задачу `validate` со статусом `failed` без повторной попытки.

## Слои и гранулярность

| Объект | Назначение, гранулярность и ключ | Правило обновления |
| --- | --- | --- |
| `stg.usgs_batches` | Один исходный документ на `batch_id text PRIMARY KEY`. Поля `sha256 text`, `payload jsonb`, `received_at timestamptz` | Пакет сохраняется один раз. Повтор с тем же SHA-256 допустим. Любое изменение байтов под прежним ID отклоняется |
| `stg.usgs_features`, `stg.usgs_typed` | SQL-представления над STG. Первое разворачивает массив в `batch_id text, feature jsonb`. Второе проецирует `batch_id text` и типизированные поля события | Данные вычисляются при чтении. `usgs_typed` используется для пакета, прошедшего проверки |
| `ods.earthquake_revisions` | Одна типизированная запись об обновлении события в источнике. Первичный ключ `(event_id, source_updated_at)` | Новые записи об изменениях добавляются. Повтор записи с теми же атрибутами пропускается. Конфликт атрибутов при равном ключе завершает транзакцию ошибкой |
| `ods.earthquake_history` | Одна строка на версию набора атрибутов события. Первичный ключ `(event_id, valid_from)` | Пересчитываются интервалы только затронутых событий |
| `ods.earthquakes` | SQL-представление актуальных строк истории. Бизнес-ключ `event_id` | Читает строки с `is_current = true` и показывает `valid_from` как `valid_since` |
| `ods.applied_batches` | Журнал прогресса. `batch_id text PRIMARY KEY` с FK на STG, `applied_at timestamptz` | Запись появляется в той же транзакции, что изменения и история |

Поля исходного события и их типизация в ODS.

| Поле GeoJSON | Поле записи об изменении | Тип PostgreSQL |
| --- | --- | --- |
| `id` | `event_id` | `text` |
| `properties.time` | `occurred_at` | `timestamptz`, миллисекунды Unix на входе |
| `properties.updated` | `source_updated_at` | `timestamptz`, миллисекунды Unix на входе |
| `properties.mag` | `magnitude` | `numeric` |
| `properties.place` | `place` | `text`, допускает `NULL` |
| `geometry.coordinates[0]` | `longitude` | `numeric`, градусы |
| `geometry.coordinates[1]` | `latitude` | `numeric`, градусы |
| `geometry.coordinates[2]` | `depth_km` | `numeric`, километры |

История хранит те же атрибуты, кроме `source_updated_at`, и добавляет `valid_from timestamptz`, `valid_to timestamptz` и вычисляемый `is_current boolean`.

## Инкремент и SCD2

Граница извлечения — переданный `batch_id`. Прогресс хранится по успешно применённым пакетам. При повторе DAG проверяет хеш входа, повторяет проверки качества и пропускает merge по записи в журнале. Для нового пакета ODS добавляет только ранее не загруженные изменения. История пересчитывается только по ключам с новыми записями об изменениях. Запись изменений, расчёт истории и отметка прогресса атомарны.

Версии упорядочены по `properties.updated` источника. Интервалы полуоткрытые `[valid_from, valid_to)`. При изменении атрибута прежняя версия закрывается временем новой. Источник может прислать обновление с новым временем и прежними значениями атрибутов. Последовательные записи с одинаковыми атрибутами образуют один интервал в истории. Последняя версия имеет `valid_to IS NULL`, а частичный уникальный индекс допускает только одну актуальную строку для события.

Опоздавшее изменение обрабатывается по времени источника, даже если пакет пришёл позже. Она может добавить исторический интервал, сохраняя актуальной самую свежую версию. Пакеты в учебном наборе добавляют события и их уточнения. Отсутствие ID в пакете не означает удаление, а отдельного сигнала об удалении в зафиксированном входе нет.

## Проверки качества

`validate` исполняет PostgreSQL-функцию `stg.check_batch`. Она проверяет, что широта задана числом от −90 до 90 и что пара `(event_id, properties.updated)` уникальна внутри пакета. Задача также отклоняет пустые пакеты.

В `batch_invalid` широта одной записи равна −120° и дважды встречается одна пара ключа и времени обновления. Вход остаётся в STG для разбора, `validate` завершается ошибкой, а `merge_ods` не выполняется.

## Запуск

Нужны Docker с командой `docker compose` и доступ к registry для первого скачивания образов. Airflow и Python-зависимости берутся из фиксированного образа `apache/airflow:2.11.0-python3.11`. Параметры подключения передаются через `.env` и `AIRFLOW_CONN_EARTHQUAKE_WAREHOUSE`. Пример содержит локальные тестовые значения. Для пароля PostgreSQL используйте символы, допустимые в URI без экранирования, или закодируйте пароль в строках подключения.

```bash
git clone "https://github.com/terrafin/de-hw2.git"
cd de-hw2
cp .env.example .env
docker compose up -d --wait
docker compose exec -T airflow-scheduler airflow dags list
```

Откройте Airflow по адресу `http://localhost:18082`. Пользователь — `admin`, пароль берётся из `AIRFLOW_ADMIN_PASSWORD`. Запускайте команды по одной. Перед следующей дождитесь завершения предыдущего запуска в интерфейсе Airflow и выполните SQL-проверку ниже.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -r initial -c '{"batch_id":"batch_001"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -r increment -c '{"batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -r replay -c '{"batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -r invalid -c '{"batch_id":"batch_invalid"}'
```

SQL-проверка показывает список пакетов в STG, результаты ODS и интервалы истории.

```bash
docker compose exec -T postgres psql -X -U airflow -d airflow -v ON_ERROR_STOP=1 < sql/02_checks.sql
docker compose exec -T postgres psql -X -U airflow -d airflow -c "SELECT feature FROM stg.usgs_features WHERE batch_id = 'batch_001';"
docker compose exec -T postgres psql -X -U airflow -d airflow -c 'SELECT * FROM ods.earthquakes ORDER BY event_id;'
```

Два запуска одного пакета должны иметь разные идентификаторы запуска Airflow и одинаковый `batch_id`. Для остановки с сохранением данных используйте `docker compose down`.

## Демонстрация

Граф получил из Airflow командой `airflow dags show usgs_earthquakes`

![Граф](evidence/dag.svg)

Результаты запуска на Docker Compose с чистым томом. Столбцы с числами показывают состояние после завершения каждого запуска.

| Запуск | Пакет | Статус DAG | Пакеты в STG / применены | Актуальные строки / уникальные ID | Строки истории |
| --- | --- | --- | ---: | ---: | ---: |
| `initial` | `batch_001` | success | 1 / 1 | 2 / 2 | 2 |
| `increment` | `batch_002` | success | 2 / 2 | 3 / 3 | 5 |
| `replay` | `batch_002` | success | 2 / 2 | 3 / 3 | 5 |
| `invalid` | `batch_invalid` | failed | 3 / 2 | 3 / 3 | 5 |

В `increment` магнитуда `us6000pgsd` меняется с 5.5 на 5.6. Интервал версии 5.5 закрыт 3 февраля 2025 года в 00:00 UTC. Для `us6000pgtj` опоздавшая версия 5.1 попала в историю за 31 января, а актуальной осталась версия 5.0 от 1 февраля. SQL-проверка вернула ноль пересекающихся интервалов. В `replay` добавлено ноль записей об изменениях. В `invalid` проверка зафиксировала одну запись с нарушением и один повтор пары ID события и времени обновления, после чего `merge_ods` получил статус `upstream_failed`.

[Логи задач и вывод SQL после всех четырёх запусков](evidence/run.txt).
