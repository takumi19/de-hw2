# ДЗ-3. Землетрясения за январь 2025 года

- [Дашборд Grafana](http://localhost:13003/d/usgs-daily/earthquakes)
- [Результаты запусков](evidence/hw3/runs.txt)

Аналитику сейсмического мониторинга нужно понять, в какие дни произошло больше всего землетрясений магнитудой от 5, как распределились события по глубине и какая максимальная магнитуда наблюдалась в каждой группе.

![Дашборд за январь](evidence/hw3/all.png)

## Данные и показатели

В [batch_january.json](sample_data/batch_january.json) сохранены остальные 149 событий [январской выборки USGS](https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2025-01-01&endtime=2025-01-31T23:59:59.999&minmagnitude=5&eventtype=earthquake&orderby=time-asc). Для каждого оставлены поля, используемые в ДЗ-2. Дашборд отражает учебную выборку с уточнениям

```mermaid
flowchart LR
    A[GeoJSON] --> B[stg.usgs_batches] --> C[ods.earthquake_history]
    C --> D[ods.earthquakes] --> E[dm.daily] --> F[Grafana]
    C --> G[dm.pending_days] --> E
```

[Витрина](sql/03_mart.sql) — агрегированная таблица PostgreSQL. Одна строка соответствует дню события в UTC и группе глубины. Первичный ключ — `(day, depth_band)`. В таблицу попадает только актуальная версия каждого события с магнитудой >= 5 и неотрицательной глубиной. Мелкие события имеют глубину менее 70 км, средние — от 70 включительно до 300 км исключительно, глубокие — от 300 км. Дни без подходящих событий не занимают строку, на графике они получают ноль.

| Поле | Смысл | Расчёт в Grafana |
| --- | --- | --- |
| `events` | Число событий, шт. | Сумма по выбранным дням и группам |
| `max_mag` | Максимальная магнитуда, безразмерная | Максимум по группам |
| `depth_sum` | Сумма глубин, км | Для средней глубины делим сумму глубин на суммарное число событий, округляем до сотых |

Таблица хранит готовые агрегаты для пяти панелей. При изменении актуальной строки триггер помещает старую и новую даты в очередь `dm.pending_days`. После загрузки ODS задача Airflow `refresh_mart` заменяет только группы затронутых дней. Пересчёт из деталей учитывает и уменьшение максимума, и переход события в другую группу. Удаление дат из очереди, пересчёт и проверки проходят в одной транзакции. При ошибке даты остаются в очереди до повтора. При первом подключении к существующей БД ДЗ-2 сервис `mart-init` строит витрину по накопленным данным.

## Запуск ДЗ-3

Понадобятся Docker Compose и доступ к registry при первом запуске. Все образы заданы в [Compose](docker-compose.yml). В корне клонированного проекта надо запустить команды приведенные ниже. Существующий `.env` можно дополнить настройками из [.env.example](.env.example). Для воспроизведения на отдельном пустом томе можно задать `export COMPOSE_PROJECT_NAME=seismic_demo` при свободных портах.

```bash
cp -n .env.example .env
docker compose up -d --wait
docker compose exec -T airflow-scheduler airflow dags list
```

Дождитесь появления `usgs_earthquakes`. Выполните четыре команды по очереди, дожидаясь статуса success каждого запуска в [Airflow](http://localhost:18082) (логин admin, пароль из `AIRFLOW_ADMIN_PASSWORD`). Airflow сам присвоит каждому запуску новый ID. Если пакеты ДЗ-2 уже загружены, достаточно выполнить последние две команды.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -c '{"batch_id":"batch_001"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -c '{"batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -c '{"batch_id":"batch_january"}'
docker compose exec -T airflow-scheduler airflow dags trigger usgs_earthquakes -c '{"batch_id":"batch_january"}'
```

Откройте [дашборд](http://localhost:13003/d/usgs-daily/earthquakes) после загрузки. Compose подключает [источник PostgreSQL](grafana/datasources/postgres.yaml) с правом чтения витрины для `seismic_reader` и импортирует [панели и SQL](grafana/dashboards/seismic.json). Просмотр доступен на localhost без входа. Для остановки используйте `docker compose down`.

## Проверка ДЗ-3

| Пакет | Пересчитано дней | Строк витрины | Событий | Макс. магнитуда |
| --- | ---: | ---: | ---: | ---: |
| batch_001 | 1 | 1 | 2 | 5,5 |
| batch_002 | 1 | 1 | 3 | 5,6 |
| batch_january | 30 | 51 | 152 | 7,1 |
| batch_january повторно | 0 | 51 | 152 | 7,1 |

Второй пакет уточнил магнитуду события `us6000pgsd` и добавил событие 1 января. При повторе январского пакета совпали и показатели, и контрольная сумма всех строк. [Протокол четырёх запусков](evidence/hw3/runs.txt).

Функция `dm.check_daily()` проверяет уникальность пары «день, группа глубины» и сверяет сумму `events` с числом актуальных событий в ODS при тех же фильтрах. Расхождение завершает задачу ошибкой. Обязательные поля защищены ограничениями `NOT NULL`.

```bash
docker compose exec -T postgres psql -U airflow -d airflow -v ON_ERROR_STOP=1 < sql/04_reconcile.sql
```

Выберите "Средние" в фильтре "Глубина". Меняются все пять панелей. Число событий падает со 152 до 17, максимум магнитуды с 7,1 до 6,1, средняя глубина растёт с 51,27 до 106,14 км. График показывает события выбранной группы, таблица сокращается до одной строки. [Независимый запрос к ODS](sql/04_reconcile.sql) для глубин 70 <= h < 300 км вернул [те же значения](evidence/hw3/checks.txt).

![Глубина от 70 до 300 км](evidence/hw3/medium.png)

## Проверка оптимизации

Для пересчёта одного дня нужен узкий диапазон времени среди актуальных записей. Частичный индекс `current_event_time` хранит только такие записи и позволяет искать по `occurred_at`. Предикат задаёт границы суток в UTC без преобразования индексируемого столбца.

```bash
docker compose exec -T postgres psql -U airflow -d airflow -v ON_ERROR_STOP=1 < sql/05_benchmark.sql
```

На маленькой выборке планировщик может предпочесть последовательное чтение. Поэтому [эксперимент](sql/05_benchmark.sql) создаёт во временной таблице 1000 копий истории со сдвигом на 31 день между копиями. На одних и тех же 154k строках запрос за 1 января 2025 года выбрал 7 событий и вернул две одинаковые группы в обоих случаях. По [EXPLAIN ANALYZE](evidence/hw3/plans.txt) последовательное сканирование потребовало 1024 обращения к локальным буферам, индексное — 4. Время в этом запуске составило ~9 и 0,014 мс соответственно. Измерение относится к поиску одного дня на масштабированной копии. Построение и поддержка индекса требуют дополнительного места и времени записи.

---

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
