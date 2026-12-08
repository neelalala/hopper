# Hopper

**Hopper** – это in-memory сервис для процессинга и батчевой записи потоковых
аналитических событий в **ClickHouse**.

---

## Проблема

Движок `MergeTree` в ClickHouse оптимизирован под вставку больших пачек данных,
но деградирует при частом `INSERT` одиночных записей

**Hopper** выступает буфферизирующим шлюзом между клиентскими приложениями /
микросерсисами и ClickHouse:

1. Принимает трафик по **HTTP** без блокировки на IO базы данных
2. Отбрасывает дубликаты и обогащает события метаданными
3. Агрегирует поток в крупные пачки и отправляет их в ClickHouse одинм native
TCP-батчем, а при недоступности СУБД – сохраняет пачки в локальный **WAL** на
диске с автоматическим досыланием

## Архитектура

```mermaid
flowchart LR
    Client([Clients]) -->|POST /events| HTTP[HTTP Transport]
    HTTP -->|non-blocking Ingest| Pipeline[Pipeline<br/>Worker Pool]
    Pipeline -->|sync processing| Chain[Processor Chain<br/>validate · dedup · enrich]
    Chain -->|keep / drop| Pipeline
    Pipeline -->|Push| Batcher[Batcher<br/>size / timer flush]
    Batcher -->|flush workers| CH[(ClickHouse)]
```

1. HTTP-хендлер кладет событие в буфферизированный канал без блокировки, если
канал полный, возвращает клиенту ошибку `429 Too Many Requests`
2. `Pipeline` упарвляет многопоточной обработкой процессоров, сама логика
обработки событий - цепь из разных процессоров
3. Сброс батчей происходит по двум триггерам: размер батча стал равен целевому
либо сработал таймер и батч не пустой
4. `Batcher` отправляет сформированные батчи в канал `flushCh`, из которого
его воркеры забирают батчи и отправляют из в ClickHouse
5. Гарантия доставки батчей `at-most-once` в случайном порядке при нескольких
воркерах `Batcher`
6. Ступенчатый Graceful Shutdown:
   1. Отключается прием новых HTTP запросов,
   2. `Pipeline` закрывает прием новых событий и дорабатывает полученные,
   3. `Batcher` закрывает прием новых событий, отправляет последний батч и
   ждет отправку батчей.

### Структура проекта

- `internal/event` – стурктура события
- `internal/transport/http/server` – приём событий, парсинг JSON, маппинг
ошибок и формирование ответа
- `internal/pipeline` – входной буффер с воркер-пулом обработчиков процессоров
- `internal/pipeline/processors` – процессоры событий
- `internal/batcher` – накопление батчей и отправка их по размеру или таймеру
- `internal/config` – конфигурация приложения
- `internal/cache` – шардированный TTL кеш

## API и схема данных

### API

Единственный HTTP-метод:

- Эндпоинт `POST /api/v1/events`
- Принимает тело со схемой:

```json
{
  "id": "27f41b0c-41e0-46fd-ba7c-cf3befe746c4",
  "name": "event name, eg: banner_clicked",
  "user_id": "user_1",
  "client_time": "2026-12-08T16:44:00Z",
  "properties": {
    "object": "or array"
  }
}
```

- Успешный ответ: `200 OK` и пустое тело
- Ошибка:
  - Невалидный JSON: `400 Bad Requst`, код ошибки `BAD_REQUEST_BODY`
  - Невалидный ID события: `400 Bad Requst`, код ошибки `BAD_EVENT_ID`
  - Буффер события переполнен: `429 Too Many Requests`, код ошибки `CHAN_IS_FULL`
  - Сервис выключается: `503 Service Unavailable`, код ошибки `SHUTTING_DOWN`
  - Внутренняя ошибка сервиса: `500 Internal Error`, код ошибки `INTERNAL_ERROR`
- Схема ответа при ошибке:

```json
{
  "error": "BAD_REQUEST_BODY",
  "message": "unable to parse request body: event json"
}
```

### Схема данных в ClickHouse

Сейчас таблица для событий должна быть строго заданной:

```sql
CREATE TABLE IF NOT EXISTS events (
  id UUID,
  name String,
  user_id String,
  client_time DateTime,
  server_time DateTime,
  ip String,
  user_agent String,
  user_os String,
  user_device String,
  properties JSON
) ENGINE = MergeTree() ORDER BY (server_time, user_id);
```

## Тестирование и бенчмарки

Запуск тестов:

```sh
make test 
# или 
# go test -v -race --count=5 ./.. 
# go vet ./...
```

### Покрытие

```text
github.com/neelalala/hopper/internal/batcher                 coverage: 94.4% of statements
github.com/neelalala/hopper/internal/cache/internal/sharded  coverage: 100.0% of statements
github.com/neelalala/hopper/internal/cache/ttl               coverage: 96.9% of statements
github.com/neelalala/hopper/internal/pipeline                coverage: 97.2% of statements
github.com/neelalala/hopper/internal/pipeline/processors     coverage: 81.8% of statements
```

## Состояние проекта

- [Этап 1. Core / v0.1](ROADMAP.md#этап-1-core--v01-ядро-конвейера-многопоточность-работа-с-http-и-clickhouse) Активная разработка
- [Этап 2. Configurable pipeline / v0.2](ROADMAP.md#этап-2-configurable-pipeline--v02-конфигурируемый-пайплайн-и-отказоустойчивость)
- [Этап 3. Lua-scripts / v0.3](ROADMAP.md#этап-3-lua-scripts--v03-поддержка-пользовательских-процессоров-на-lua-из-конфигурации)
- [Этап 4. Dynamic ClickHouse schema / v0.4](ROADMAP.md#этап-4-dynamic-clickhouse-schema--v04-динамическая-схема-и-маппинг-на-таблицу-пользователя)
- [Этап 5. MVP / v1.0](ROADMAP.md#этап-5-mvp--v10-оптимизация-и-observability)
