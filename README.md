# TripGo

Сервис хранит поездки и координаты водителей. Создать поездку можно по HTTP, gRPC
или командой из Kafka. Когда поездка заканчивается, сервис отправляет событие
`trip.completed` в Kafka.

## Запуск

Нужны Go 1.26+, Docker и `tripgoctl`.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

`tripgoctl connect` покажет адреса PostgreSQL, Push Service, Redpanda и ссылки
на Grafana, Prometheus и Jaeger. `make run` берёт настройки из
[.env.example](.env.example), а затем подставляет значения из локального `.env`.

По умолчанию HTTP слушает порт 8080, gRPC открывается на 9091.
Проверить подключение к базе можно командой `curl -i localhost:8080/ready`.

## Устойчивость

Если Push Service отвечает две секунды, а на задачу есть одна, воркер
освободится через секунду. В `PUSH_REQUEST_TIMEOUT` входит всё время
от начала задачи до последнего ответа, включая паузы между попытками.
При отмене контекста воркер сразу прекращает ждать.

### Повторные вызовы

У Push и Kafka общий алгоритм повторов. По умолчанию есть три попытки
вместе с первой. Если первая попытка не удалась, следующая начнётся
через 80–120 мс. После второй ошибки пауза составит 160–240 мс.
Разброс нужен, чтобы все воркеры не повторяли запрос одновременно.

| Параметр | По умолчанию | За что отвечает |
|---|---:|---|
| `PUSH_RETRY_MAX_ATTEMPTS` | 3 | Число попыток на один вызов |
| `PUSH_BACKOFF_INITIAL` | 100ms | Первая пауза до добавления случайного отклонения |
| `PUSH_BACKOFF_MULTIPLIER` | 2 | Во сколько раз растёт пауза |
| `PUSH_BACKOFF_JITTER` | 0.2 | Отклонение до 20% в обе стороны |
| `PUSH_BACKOFF_MAX` | 2s | Максимальная пауза с учётом отклонения |
| `PUSH_REQUEST_TIMEOUT` | 1s | Время на задачу воркера |
| `KAFKA_PUBLISH_TIMEOUT` | 2s | Время на публикацию в Kafka со всеми повторами |

Воркер повторяет `SendPush` с тем же `request_id` при `UNAVAILABLE`,
`DEADLINE_EXCEEDED`, `INTERNAL` и `RESOURCE_EXHAUSTED`. В последнем случае
он сначала проверяет `retry-after` в заголовках и трейлерах gRPC.
Если сервер прислал число секунд или HTTP-дату, воркер использует эту
паузу в пределах оставшегося времени. При `INVALID_ARGUMENT` повторять
запрос нет смысла, пока не исправлены входные данные.

Для Kafka повторы включены при сетевых ошибках, таймаутах и ошибках,
которые брокер помечает как временные.

### Ограничение запросов к Push Service

Все воркеры делят один token bucket. В нём помещается 40 токенов
(`PUSH_RATE_LIMIT_BURST`), за секунду добавляется 20
(`PUSH_RATE_LIMIT_RPS`). Каждый вызов, даже повторный, стоит один токен.

Если токены закончились, воркер сразу завершает задачу с ошибкой.
Я выбрал такой вариант, чтобы воркеры не простаивали в ожидании токена.
Если за это время водитель так и не пришлёт координаты, сканер снова
поставит поездку в очередь.

### Circuit breaker

В обычном режиме (`closed`) сервис считает временные ошибки подряд.
После пяти ошибок (`PUSH_BREAKER_FAILURES`) он переходит в `open`.
Теперь задачи сразу завершаются с ошибкой, запросы в сеть не уходят.

Через 10 секунд (`PUSH_BREAKER_COOLDOWN`) следующий запрос становится
пробным. В режиме `half-open` одновременно идёт только одна проба.
Два успеха подряд (`PUSH_BREAKER_SUCCESSES`) возвращают сервис в `closed`.
Если проба не удалась, снова начинается пауза.

### Как проверял

Сравнил версию `410833d` и текущую реализацию на восьми активных поездках
без координат. Оба прогона длились по 13 секунд. Сканер запускался каждые
2 секунды, работали 4 воркера. На задачу оставил 1 секунду, паузу
после открытия circuit breaker сократил до 6 секунд.

В первом сценарии выставил `fail_rate=0.5` и `latency_ms=2000`.

| Prometheus при fail_rate=0.5 и latency_ms=2000 | До | После |
|---|---:|---:|
| Вызовы Push, `rpc_client_duration_seconds_count` | 36 | 9 |
| Неуспешные задачи, `tripgo_position_requests_total{result="error"}` | 36 | 36 |
| Сумма времени задач, `tripgo_position_requests_duration_seconds_sum` | 36,03 с | 9,01 с |

В обоих случаях Push отвечал дольше, чем воркер мог ждать. Поэтому
все 36 задач завершились с ошибкой. Во втором прогоне 27 из них
завершились сразу, без обращения к Push Service.

Отдельно выставил `fail_rate=1` без задержки. Первая проба закончилась
ошибкой, и circuit breaker снова открылся. После сброса настроек
в Prometheus увидел переход из `half-open` в `closed` и 18 успешных запросов.

Чтобы повторить проверку, запусти сервис с активными поездками без
свежих координат. В другом терминале из корня проекта выполни команды
по очереди, оставляя между ними время на несколько проходов сканера.

```bash
source .env
push_admin="${PUSH_ADMIN_URL:-$PUSH_HTTP_URL}/admin/behaviour"
curl -fsS "$push_admin" -H 'Content-Type: application/json' -d '{"fail_rate":0.5,"latency_ms":2000}'
curl -fsS "$push_admin" -H 'Content-Type: application/json' -d '{"fail_rate":1,"latency_ms":0}'
curl -fsS "$push_admin" -H 'Content-Type: application/json' -d '{"fail_rate":0,"latency_ms":0}'
```

Последняя команда сбрасывает ошибки и задержку. В `tripgoctl` версии
0.1.2 адрес админки лежит в `PUSH_HTTP_URL`.

## Transactional Outbox

Раньше сервис сначала завершал поездку в PostgreSQL, потом отправлял
событие в Kafka. Если между этими действиями процесс падал, в базе
поездка уже была завершена, а в Kafka о ней никто не узнавал.
Поэтому для пятой работы я выбрал outbox.

Теперь `Finish` в одной транзакции обновляет `trips`, добавляет запись
в историю статусов и сохраняет `TripCompletedEvent` в `outbox_events`.
Если любая из записей не удалась, PostgreSQL откатывает все три.
После фиксации транзакции клиент получает ответ, даже если Kafka недоступна.

[Воркер](internal/worker/outbox/worker.go) раз в секунду
(`OUTBOX_POLL_INTERVAL`) берёт до 100 событий (`OUTBOX_BATCH_SIZE`).
Для каждой поездки он выбирает только первое неотправленное событие
по `created_at` и `id`. Если оно ждёт повтора, следующие события этой
поездки тоже ждут. Благодаря `FOR UPDATE SKIP LOCKED` другие экземпляры
сервиса пропускают строки, которые уже обрабатывает этот воркер.

Когда Kafka подтверждает запись, воркер заполняет `published_at`.
При ошибке он увеличивает `attempts`, записывает причину в `last_error`
и рассчитывает `next_attempt_at` по тем же правилам, что и для Push.
Лимит в три попытки действует на одну публикацию. Само событие остаётся
в таблице и снова попадает в выборку, когда приходит время повтора.

Возможна повторная доставка, если Kafka приняла сообщение, а воркер
не успел зафиксировать `published_at`. У копий одинаковый `event_id`,
по нему получатель может отсеять дубли. Ключ сообщения в Kafka равен `trip_id`.

### Проверка с остановленным брокером

На тестовом стенде я остановил Redpanda и завершил поездку через
`POST /api/v1/trips/{tripId}/finish`. Статус сменился на `completed`.
В outbox у события было две неудачные попытки, а `published_at` оставался пустым.

```sql
SELECT id, aggregate_id, published_at, attempts, next_attempt_at, last_error
FROM outbox_events ORDER BY created_at DESC LIMIT 10;
```

После запуска Redpanda воркер заполнил `published_at` и очистил
`last_error`. В топике `trip.events.v1` я нашёл сообщение с тем же
`event_id`, что и `id` в таблице.

## HTTP API

| Операция | Запрос | Ответ |
|---|---|---|
| Создание | `POST /api/v1/trips` | `201`, поездка и `Location`. Если водитель занят, `409 driver_busy` |
| Получение | `GET /api/v1/trips/{tripId}` | `200`. Если поездка не найдена, `404 trip_not_found` |
| Завершение | `POST /api/v1/trips/{tripId}/finish` с пустым телом | `200`. Если поездка уже завершена, `409 trip_completed` |
| Сохранение координаты | `POST /api/v1/trips/{tripId}/positions` | `201`, точка маршрута |
| Маршрут | `GET /api/v1/trips/{tripId}/positions` | `200`, все точки по `recorded_at` и `id` |
| Liveness | `GET /health` | `200`, без обращения к БД |
| Readiness | `GET /ready` | `200` или `503` по результату проверки БД |

Ошибки API приходят в формате `application/problem+json` по RFC 9457.
При `400 invalid_request` в ответе есть путь к полю, например
`start_point.latitude`. Внутренние ошибки возвращают `500 internal_error`
без SQL и стектрейса. У `/ready` свой формат. Если база недоступна,
он отвечает `503` со статусом `unavailable`.

Пример запроса на создание поездки из [OpenAPI](contracts/openapi/trip-service.openapi.yaml)

```bash
curl -i localhost:8080/api/v1/trips -H 'Content-Type: application/json' -d '{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.929, "longitude": 30.3626},
  "price": 1450
}'
```

## Опрос устаревших поездок

`Сканер → очередь → воркеры → Push Service`

Раз в `POSITION_CHECK_INTERVAL` сканер ищет активные поездки, по которым
дольше `POSITION_STALE_AFTER` нет свежих координат. Если водитель ещё
не присылал ни одной точки, отсчёт идёт от начала поездки.

Сканер читает по `POSITION_SCAN_BATCH_SIZE` строк и продолжает с последней
пары `(stale_at, id)`. В очереди у поездки может быть только одна задача.
Когда приходит новая координата, сервис снимает задачу с очереди.

Если очередь заполнена, приоритет у поездки, которая дольше ждёт координат.
Она может вытеснить самую свежую задачу. Если новая задача не попала
в очередь, сканер прерывает обход и в следующий раз начинает с первой порции.

## gRPC API

[Protobuf-контракт](contracts/proto/trip/v1/trip_service.proto) описывает
`tripgo.trip.v1.TripService`. Сервер слушает `GRPC_ADDR`, поддерживает
`grpc.health.v1.Health` и reflection.

| Метод | Действие |
|---|---|
| `CreateTrip` | Создаёт поездку |
| `GetTrip` | Возвращает поездку и её текущий статус |
| `FinishTrip` | Завершает поездку и сохраняет событие в outbox |
| `AddPosition` | Сохраняет координату |
| `ListPositions` | Возвращает точки маршрута по времени записи и ID. Доступны включительные границы `from`, `to` и ограничение `limit` |
| `WatchTripPositions` | Передаёт новые координаты активной поездки |

| Ошибка | gRPC | HTTP |
|---|---|---|
| Ошибка валидации | `INVALID_ARGUMENT` | 400 |
| `ErrTripNotFound` | `NOT_FOUND` | 404 |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | 409 |
| `ErrDriverBusy` | `ALREADY_EXISTS` | 409 |
| Внутренняя ошибка | `INTERNAL` | 500 |

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/GetTrip
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

В примерах `TRIP_ID` нужно взять из ответа на создание поездки.
У каждого подписчика `WatchTripPositions` есть буфер на 16 координат.
Клиент получает точки после записи в БД. Когда поездка заканчивается,
у клиента есть две секунды, чтобы дочитать буфер. При переполнении
буфера или превышении этого времени поток закрывается с `RESOURCE_EXHAUSTED`.

## Kafka

| Топик | Ключ | Сообщение | Заголовки |
|---|---|---|---|
| `trip.events.v1` | `trip_id` | `TripCompletedEvent` | `event_type=trip.completed`, `event_id`, `content-type=application/json` |
| `trip.commands.v1` | `driver_id` | `CreateTripCommand` | `content-type=application/json` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходное сообщение | Исходные заголовки и `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

[Примеры сообщений](contracts/events/README.md)

Команды одного водителя попадают в одну партицию. Внутри неё consumer
читает сообщения по порядку. Параллельно он обрабатывает до четырёх партиций.

При создании поездки сервис сохраняет `command_id`, саму поездку и историю
в одной транзакции. Повтор той же команды получает статус `duplicate`.
Если у водителя уже есть активная поездка, новая команда с другим ID
попадёт в DLQ с причиной `driver_busy`. Туда же уходят ошибки разбора JSON,
валидации и записи в базу.

Consumer подтверждает следующий оффсет после обработки команды, обнаружения
дубля или подтверждения записи в DLQ. Если запись в DLQ не удалась,
consumer переподключается и читает проблемное сообщение снова. Если сбой
произошёл после отправки в DLQ, но до сохранения оффсета, в DLQ возможны дубли.

## Архитектура

`cmd/trip-service` читает конфигурацию и запускает серверы. Зависимости
собираются в `internal/container`. HTTP и gRPC вызывают одни и те же
сценарии из `internal/usecase/trip`. Правила создания и завершения поездки
лежат в `internal/domain/trip`, запросы к PostgreSQL в `internal/repository/trip`.

Интерфейсы объявлены в `contract.go` рядом с кодом, который их использует.
Например, для завершения поездки нужны чтение, обновление статуса и запись
события в outbox. Методы работы с координатами этому сценарию не нужны.

## Решения

Для поездок хватает `Read Committed`. Частичный уникальный индекс запрещает
две активные поездки у одного водителя. При завершении запрос обновляет
только строку со статусом `active`. Если одновременно придут два запроса,
только один из них изменит статус и запишет событие.

Менеджер транзакций передаёт транзакцию через контекст. Вложенный `Do`
для того же пула использует уже открытую транзакцию. При ошибке, панике
или отмене запроса менеджер откатывает изменения в отдельном контексте с таймаутом.

## Проверки

Для линтера нужен `golangci-lint` 2.x, для генерации кода нужен `protoc`.
Примеры запросов к gRPC используют `grpcurl`.

| Команда | Что делает |
|---|---|
| `make generate` | Генерирует protobuf, OpenAPI и gomock. Версии Go-плагинов закреплены в `go.mod` |
| `make lint` | Запускает обязательные линтеры курса, gofumpt и gci |
| `make test` | Запускает все unit-тесты с `-race`, затем считает покрытие domain/usecase |
| `make test-integration` | Проверяет PostgreSQL и Redpanda с `-race`, тегом `integration` и `-count=2` |

Для unit-тестов стенд можно не запускать. Тесты повторов, лимитера
и circuit breaker используют виртуальное время из `testing/synctest`.

Интеграционные тесты создают отдельные схемы PostgreSQL, временные топики
и группы Kafka. [Тест outbox](internal/repository/trip/outbox_integration_test.go)
проверяет откат транзакции, повтор после сбоя, порядок событий и работу
двух экземпляров воркера.

`make migrate-down` откатывает последнюю миграцию. Для версии 6 это удалит
таблицу `outbox_events` вместе с неотправленными событиями.

## Логи и метрики

По `trace_id` из JSON-лога можно найти запрос в Jaeger. В логе
`request handled` видны метод, шаблон маршрута, статус и время обработки.
В Grafana можно импортировать [дашборд сервиса](deploy/grafana/trip-service.json).
В Prometheus точки в названиях заменяются на подчёркивания, например
`tripgo.trips.created` становится `tripgo_trips_created_total`.

| Метрика | Что смотреть |
|---|---|
| `tripgo.retry.attempts` | Для `push.send` и `kafka.publish` отдельно видны повторы, успехи и исчерпание попыток или времени (`retry`, `success`, `exhausted`) |
| `tripgo.ratelimit.decisions` | Сколько вызовов `push.send` лимитер пропустил (`allowed`) и отклонил (`throttled`) |
| `tripgo.breaker.transitions` | Из какого состояния (`from`) в какое (`to`) перешёл circuit breaker |
| `tripgo.outbox.pending` | Сколько событий ждёт отправки |
| `tripgo.outbox.age` | Возраст самого старого неотправленного события в секундах |
| `tripgo.outbox.published` | Сколько публикаций завершилось с `ok` и с `error` |

| Метрика OTel | Тип | Атрибуты |
|---|---|---|
| `http.server.request.duration` | histogram, секунды | метод, шаблон маршрута, HTTP-статус |
| `http.server.active_requests` | up-down counter | метод, шаблон маршрута |
| `db.client.operation.duration` | histogram, секунды | операция, коллекция, тип ошибки |
| `tripgo.trips.created` | counter | без дополнительных атрибутов |
| `tripgo.trips.completed` | counter | без дополнительных атрибутов |
| `tripgo.trips.active` | observable gauge | без дополнительных атрибутов |
| `rpc.server.duration`, `rpc.client.duration` | histogram, секунды | `rpc.method`, `rpc.grpc.status_code` |
| `messaging.publish.duration` | histogram, секунды | `messaging.destination.name` |
| `tripgo.events.published` | counter | `event_type`, `result=ok/error` |
| `tripgo.commands.consumed` | counter | `result=ok/duplicate/dlq` |
| `tripgo.consumer.lag` | gauge | суммарный lag группы по топику команд |

## Настройки

Параметры повторов, лимитера и circuit breaker описаны в разделе
[Устойчивость](#устойчивость), настройки воркера в разделе
[Transactional Outbox](#transactional-outbox). Остальные переменные
с примерами значений есть в [.env.example](.env.example).

| Переменные | Назначение |
|---|---|
| `HTTP_ADDR` | адрес HTTP-сервера |
| `HTTP_READ_TIMEOUT`, `HTTP_READ_HEADER_TIMEOUT` | таймауты чтения |
| `HTTP_WRITE_TIMEOUT`, `HTTP_IDLE_TIMEOUT` | таймаут записи и простоя |
| `LOG_LEVEL` | debug/info/warn/error |
| `SHUTDOWN_TIMEOUT` | общее время на остановку |
| `DATABASE_URL` | адрес PostgreSQL из `.env` |
| `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS` | размер пула |
| `DATABASE_MAX_CONN_LIFETIME` | срок жизни соединения |
| `DATABASE_CONNECT_TIMEOUT`, `DATABASE_QUERY_TIMEOUT` | таймаут подключения и операций БД |
| `OTEL_SERVICE_NAME`, `SERVICE_VERSION` | имя сервиса и версия сборки |
| `OTEL_RESOURCE_ATTRIBUTES` | namespace и environment ресурса |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес коллектора из `.env` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` или `grpc` |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | sampler SDK и его аргумент, если нужен |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | таймаут экспорта в миллисекундах |
| `OTEL_METRIC_EXPORT_INTERVAL` | интервал экспорта метрик в миллисекундах, в примере 5000 |
| `POSITION_CHECK_INTERVAL`, `POSITION_STALE_AFTER` | период сканирования и возраст координаты для проверки |
| `POSITION_SCAN_BATCH_SIZE` | размер порции SQL, по умолчанию 100 |
| `POSITION_WORKERS`, `POSITION_QUEUE_SIZE` | число воркеров и ёмкость очереди |
| `GRPC_ADDR` | адрес gRPC-сервера |
| `PUSH_GRPC_ADDR`, `PUSH_REQUEST_TIMEOUT` | адрес Push Service и общий таймаут задачи |
| `BROKER_BROKERS` | адреса брокеров через запятую |
| `TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC` | топики событий, команд и DLQ |
| `CONSUMER_GROUP` | группа потребителей команд |
| `PUSH_HTTP_URL` | адрес для ручной настройки Push Service |
