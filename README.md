# Сервис популярных поисковых запросов

Go-микросервис для подсчета популярных поисковых запросов маркетплейса в окне последних пяти минут. Сервис читает события из Kafka, пропускает их через антифрод-пайплайн, агрегирует счетчики в памяти и отдает заранее рассчитанный Top-N через HTTP API.

Основной упор сделан на сценарий, где чтений в 10-50 раз больше, чем записей: `/top` не пересчитывает топ на каждый запрос, а читает готовый snapshot из `atomic.Value`.

## Быстрый старт

```bash
docker compose down -v
cp .env.example .env
make up
curl localhost:8080/ready
curl 'localhost:8080/top?limit=5'
curl localhost:9090/metrics
make produce
make test
make bench
```

Основной API доступен на `:8080`. Метрики Prometheus доступны отдельно на `:9090/metrics`. Kafka в `docker-compose.yml` использует официальный образ `apache/kafka:3.7.1` в single-node KRaft-режиме; topic `search-events` создается init-контейнером `kafka-init`.

## Конфигурация

В репозитории есть два файла:

- `.env` — значения для локального `docker compose`.
- `.env.example` — пример конфигурации для запуска вне compose.

Поддерживаемые переменные окружения:

| Переменная | Значение по умолчанию | Назначение |
|---|---:|---|
| `KAFKA_BROKERS` | `localhost:9092` | Список Kafka brokers через запятую |
| `KAFKA_TOPIC` | `search-events` | Kafka topic с поисковыми событиями |
| `KAFKA_GROUP_ID` | `trending-service` | Consumer group |
| `KAFKA_BATCH_SIZE` | `500` | Максимальный размер batch перед commit |
| `WARMUP_DURATION` | `5m` | Историческое окно для warmup |
| `REBUILD_INTERVAL` | `1s` | Частота пересборки Top-N snapshot |
| `FRAUD_IP_RPS` | `10` | RPS на IP для rate limiter |
| `FRAUD_IP_BURST` | `20` | Burst на IP для rate limiter |
| `FRAUD_BURST_THRESHOLD` | `5.0` | Порог burst detector |
| `BLOOM_CAPACITY` | `1000000` | Ожидаемая емкость Bloom filter |
| `BLOOM_FP_RATE` | `0.01` | Целевая false positive rate Bloom filter |
| `HTTP_ADDR` | `:8080` | Адрес основного HTTP API |
| `METRICS_ADDR` | `:9090` | Адрес Prometheus metrics сервера |

`BUCKET_SECONDS` намеренно не является конфигурацией: структура данных по заданию фиксирует окно `30 x 10s = 5 минут`.

## Контракт Kafka payload

Topic: `search-events`

```json
{
  "query_norm": "кроссовки nike",
  "user_id": "u_8f3a9b",
  "session_id": "s_4c2d1e",
  "ip": "213.87.0.0",
  "timestamp_ms": 1748123456789
}
```

`query_norm` — ключ агрегации. Producer уже должен привести его к нормализованному виду: lowercase, trim, collapsed whitespace. Остальные поля используются только для антифрода и не попадают в агрегированные счетчики.

## HTTP API

| Метод | Путь | Описание |
|---|---|---|
| `GET` | `/top?limit=N` | Top-N запросов за последние пять минут, `limit` от 1 до 100, по умолчанию 10 |
| `POST` | `/stoplist` | Добавить слово или фразу в горячий стоп-лист |
| `DELETE` | `/stoplist/{word}` | Удалить слово или фразу из стоп-листа |
| `GET` | `/stoplist` | Получить текущий стоп-лист |
| `GET` | `/health` | Liveness probe |
| `GET` | `/ready` | Readiness probe, возвращает `503` до завершения warmup |

Метрики не доступны на публичном API-порту. Для Prometheus используется отдельный endpoint:

```bash
curl localhost:9090/metrics
```

## OpenAPI

Статическая OpenAPI 3 документация лежит в:

```text
docs/openapi.yaml
```

Ее можно открыть в Swagger Editor, Swagger UI или Redoc. Генератор документации не подключен намеренно: по условию проекта нельзя добавлять лишние зависимости.

## Архитектура

### Aggregator

Счетчики хранятся в 256 шардах. Шард выбирается через inline FNV-1a 32-bit:

```go
fnv32a(query) & (NumShards - 1)
```

Внутри каждого shard:

- `map[string]*[30]int64`
- 30 бакетов
- каждый bucket равен 10 секундам
- суммарное окно равно 5 минутам

Ротация бакетов выполняется одним глобальным ticker’ом. Он последовательно проходит все 256 шардов и берет write lock только на один shard за раз.

### Top-N snapshot

Top-N пересобирается фоновым процессом раз в секунду. Алгоритм проходит по шардам, суммирует бакеты и держит min-heap на 1000 элементов. Готовый результат публикуется в `atomic.Value`.

HTTP handler `/top` не берет shard lock и не считает top на лету. Он возвращает zero-copy subslice из текущего snapshot.

### Stop-list

Stop-list хранится в `sync.Map` и обновляется без рестарта. События всегда записываются в агрегатор, а фильтрация stop-list применяется только при пересборке snapshot. Благодаря этому удаление слова из stop-list начинает работать на следующем rebuild и не требует ждать полное пятиминутное окно.

### Fraud pipeline

Антифрод реализован как Chain of Responsibility:

- `IPRateLimiter` — per-IP token bucket на `golang.org/x/time/rate`.
- `SessionBloomFilter` — дедупликация пары `session_id|query_norm` через собственный Bloom filter.
- `BurstDetector` — сравнение текущего 10-секундного окна с предыдущим baseline.

### Kafka consumer и warmup

Consumer читает Kafka через `github.com/segmentio/kafka-go`, обрабатывает batch и делает manual commit после обработки.

Warmup перед readiness:

- получает список partitions с fallback по brokers;
- создает временные partition readers;
- делает seek к `now - WARMUP_DURATION`;
- прогревает partitions параллельно;
- проверяет lag только после попыток чтения, чтобы не завершиться ложным `lag=0`.

Если warmup не успел завершиться за 30 секунд, ошибка логируется, а сервис становится ready в degraded mode. Это соответствует wiring-логике задания: warmup важен, но неполный warmup не должен навсегда блокировать старт.

## Метрики

Prometheus endpoint:

```text
http://localhost:9090/metrics
```

Основные метрики:

- `trending_events_processed_total{status}`
- `trending_top_rebuild_duration_seconds`
- `trending_top_cache_age_seconds`
- `trending_consumer_lag_messages{partition}`
- `trending_fraud_dropped_total{filter}`
- `trending_active_queries_total`

## Тесты и benchmark

```bash
make test
make bench
```

Покрыты:

- `aggregator.Shard`: increment, rotate, sum
- `aggregator.Aggregator`: record, rebuild, stop-list filtering
- `fraud.IPRateLimiter`
- `fraud.BurstDetector`
- `fraud.SessionBloomFilter`
- `stoplist.StopList` с конкурентным доступом
- `pkg/bloom.Filter` с проверкой false positive rate

Benchmark hot path:

```text
BenchmarkAggregatorRecord-8    310114099    17.97 ns/op    0 B/op    0 allocs/op
```

Фактические числа зависят от CPU, но hot path не аллоцирует.

## Нагрузочное тестирование

Команда:

```bash
make load-test
```

Фактически выполняет:

```bash
hey -n 100000 -c 200 -q 0 'http://localhost:8080/top?limit=10'
```

Результат локального прогона:

| Метрика | Значение |
|---|---:|
| Всего запросов | `100000` |
| Успешные ответы | `100000 x 200 OK` |
| Общее время | `2.9634s` |
| Requests/sec | `33745.0501` |
| Average latency | `5.9ms` |
| Fastest | `0.1ms` |
| Slowest | `88.9ms` |
| Total data | `6.1 MB` |
| Size/request | `61 B` |

Latency distribution:

| Percentile | Latency |
|---|---:|
| p10 | `3.3ms` |
| p25 | `4.3ms` |
| p50 | `5.3ms` |
| p75 | `6.5ms` |
| p90 | `8.8ms` |
| p95 | `10.8ms` |
| p99 | `17.4ms` |

Результат показывает, что read path стабильно выдерживает 200 concurrent readers и больше 33k RPS на локальном стенде. При этом p99 в этом конкретном прогоне выше целевого `5ms`, поэтому это зафиксировано как фактический результат, а не как выполненный SLO.

## Компромиссы

| Решение | Плюсы | Цена |
|---|---|---|
| In-memory агрегация | Очень быстрые чтения и записи, нет БД | При рестарте состояние восстанавливается только через Kafka warmup |
| Precomputed Top-N | `/top` не сканирует шарды и хорошо держит read-heavy нагрузку | Snapshot может отставать на `REBUILD_INTERVAL` |
| Stop-list только на rebuild | Удаление слова из stop-list видно почти сразу | Заблокированные слова продолжают занимать память до ротации бакетов |
| Bloom filter для dedup | Ограниченная память на дедупликацию | Возможны false positive и редкие дропы легитимных событий |
| Per-process state | Простая архитектура и быстрый hot path | При горизонтальном масштабировании состояние распределено по репликам |
| Отдельный metrics port | Меньше утечек внутренней телеметрии через публичный API | Нужно отдельно настраивать scrape target |

## Проблемы постановки задачи и как они решены

| Проблема | Решение |
|---|---|
| Не было явно описано, что делать с уже накопленными счетчиками при удалении слова из stop-list | События всегда пишутся в агрегатор, stop-list применяется только при rebuild snapshot |
| В требованиях есть `GET /metrics`, но метрики на публичном порту могут раскрывать внутреннюю телеметрию | Метрики вынесены на отдельный `METRICS_ADDR`, в compose это `:9090` |
| `BucketSeconds` был указан как конфиг, но структура данных строго задает 30 бакетов по 10 секунд | Убрана ложная конфигурируемость, bucket duration оставлен константой |
| Warmup должен блокировать readiness, но wiring в задании делает ошибку warmup non-fatal | Warmup выполняется до readiness; при ошибке сервис стартует в degraded mode и пишет warning |
| Не задана долговечность stop-list | Stop-list сделан in-memory, так как в задании запрещены БД и внешние хранилища |
| Не описан формат OpenAPI-документации | Добавлен статический `docs/openapi.yaml` без генератора и дополнительных зависимостей |

## Make targets

```bash
make up          # поднять Kafka, сервис, Prometheus и Grafana
make down        # остановить стек и удалить volumes
make test        # go test ./... -v -race
make bench       # benchmark aggregator hot path
make load-test   # нагрузочный тест /top через hey
make produce     # отправить 10000 тестовых событий в Kafka
```

Если Kafka уже запускалась со старой конфигурацией, перед новым стартом обязательно выполните:

```bash
docker compose down -v
docker compose up -d --build
```

## Ограничения

- Сервис не использует БД, Redis или другое внешнее хранилище.
- Stop-list не переживает рестарт.
- Top-N является per-service-instance snapshot.
- `make load-test` требует установленный `hey`.
