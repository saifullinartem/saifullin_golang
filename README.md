# TripGo

Сервис поездок для курса «Разработка микросервисов на Go». Поддерживает HTTP и
gRPC, опрашивает Push Service и обменивается событиями и командами через Kafka.

## Запуск

Для работы нужны Go 1.26+, Docker, `tripgoctl` и `golangci-lint` 2.x.
Для `make generate` нужен `protoc`, для ручной проверки gRPC пригодится `grpcurl`.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

В `environment.toml` включены PostgreSQL, Push Service, наблюдаемость и Redpanda.
`make run` сначала читает `.env.example`, затем `.env`. Значения из `.env`
имеют приоритет. `tripgoctl connect` подставляет адреса окружения.
Файлы `.env` и `.tripgo/` исключены из Git.

Ссылки на Jaeger, Grafana, Prometheus и Redpanda Console выводит `tripgoctl connect`.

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

Успешные ответы и ответы health/ready возвращаются как `application/json`.
Ошибки операций поездок и роутинга имеют формат `application/problem+json`
по RFC 9457. У `/ready` при недоступной БД остаётся ответ из исходного
контракта, `503` и JSON со статусом `unavailable`.

Невалидный запрос получает `400 invalid_request`, внутренняя ошибка возвращает
`500 internal_error`. SQL, пароли и стектрейс в ответ не попадают. Неизвестный
маршрут получает `404 not_found`, неподдерживаемый метод получает
`405 method_not_allowed` с заголовком `Allow`. Оба ответа имеют формат `Problem`.

В ошибках валидации указан полный путь поля, например `start_point.latitude`.
Исходную причину можно получить через `errors.Is` и `errors.As`. Ошибки
параметров OpenAPI сохраняют имя `tripId` или `Idempotency-Key`.

Пример тела запроса на создание поездки

```json
{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.929, "longitude": 30.3626},
  "price": 1450
}
```

[Контракт](contracts/openapi/trip-service.openapi.yaml) содержит операции
поездок, координат и проверки состояния.

### Опрос устаревших поездок

Фоновая схема работает как `сканер → ограниченная приоритетная очередь → фиксированный
пул воркеров → Push Service`. Сканер раз в `POSITION_CHECK_INTERVAL` выбирает
активные поездки, у которых `last_position_at` или `started_at` старше
`POSITION_STALE_AFTER`, порциями по `POSITION_SCAN_BATCH_SIZE` строк. Продолжение
порций идёт по ключу `(stale_at, id)`. Повторная постановка одной поездки
подавляется. При заполненной очереди более старая поездка вытесняет самую свежую,
а более свежая задача отбрасывается. Координата удаляет поездку из множества
ожидающих задач. При первом отказе постановки сканер завершает текущий
обход. На следующем тике выборка начинается с первой порции.

Push-гейтвей вызывает `tripgo.push.v1.PushService/SendPush` по gRPC.
Одно соединение используется всем пулом, каждый вызов ограничен
`PUSH_REQUEST_TIMEOUT`. `UNAVAILABLE`, `DEADLINE_EXCEEDED` и
`RESOURCE_EXHAUSTED` видны в логах и метриках по коду ответа.

## gRPC API

[Protobuf-контракт](contracts/proto/trip/v1/trip_service.proto) описывает
`tripgo.trip.v1.TripService`. Сервер слушает `GRPC_ADDR`, поддерживает
`grpc.health.v1.Health` и reflection.

| Метод | Действие |
|---|---|
| `CreateTrip` | Создаёт поездку |
| `GetTrip` | Возвращает поездку и её текущий статус |
| `FinishTrip` | Завершает поездку и публикует событие |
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

Для подписки на поездку у каждого клиента отдельный буфер на 16 координат.
При переполнении поток завершается с `RESOURCE_EXHAUSTED`. Координаты
поступают после сохранения через HTTP или gRPC. После завершения поездки поток
отдаёт сохранённые точки из буфера и закрывается. Если клиент не успевает
прочитать остаток за две секунды, поток завершается с `RESOURCE_EXHAUSTED`.
Отключение клиента и остановка сервиса закрывают подписку.

## Kafka

| Топик | Ключ | Сообщение | Заголовки |
|---|---|---|---|
| `trip.events.v1` | `trip_id` | `TripCompletedEvent` | `event_type=trip.completed`, `event_id`, `content-type=application/json` |
| `trip.commands.v1` | `driver_id` | `CreateTripCommand` | `content-type=application/json` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходное сообщение | Исходные заголовки и `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Ключ водителя помещает его команды в одну партицию и сохраняет их порядок.
События одной поездки группируются по ключу поездки. Тела и пример команды
есть в [контрактах событий](contracts/events/README.md).

Consumer группы `trip-service` обрабатывает сообщения по порядку внутри
каждой партиции. Одновременно обрабатывается до четырёх партиций. Чтение
занятой партиции возобновляется после коммита её оффсета. В это время другие
партиции могут читать, обрабатывать и подтверждать свои сообщения.
В одной транзакции usecase резервирует `command_id` через
`INSERT ... ON CONFLICT DO NOTHING`, затем создаёт поездку и историю.
Отложенный внешний ключ позволяет зарезервировать команду перед созданием
поездки и проверяет ссылку на commit. При ошибке откатываются все записи.

После успешной обработки, обнаружения дубля или подтверждённой публикации
в DLQ consumer вручную коммитит следующий оффсет. Сбой между результатом
обработки и коммитом оффсета даёт повторную доставку. Повтор известного
`command_id` учитывается как `duplicate`. Новый ID для занятого водителя
уходит в DLQ с `driver_busy`. Ошибки JSON, валидации и PostgreSQL отправляются
в DLQ за одну попытку бизнес-обработки. Если брокер не подтвердил запись
в DLQ, consumer сохраняет оффсет перед проблемным сообщением и переподключается.
После восстановления запись может прийти повторно. При рестарте возможны
и дубли в DLQ.

Публикация `TripCompletedEvent` начинается после commit завершения поездки.
Если процесс упадёт между commit и публикацией или брокер вернёт ошибку,
событие может потеряться. Ошибка логируется и увеличивает счётчик с
`result=error`, завершённая поездка остаётся в БД, клиент получает успешный ответ.

Для проверки опубликуйте в Redpanda Console валидную команду с новым
`command_id` и свободным водителем, повторите её, затем отправьте битый JSON
с тем же ключом. По команде должна появиться одна поездка, а битый JSON
должен появиться в DLQ. Завершите поездку и проверьте `trip.events.v1`.
Команду `rpk group describe trip-service` с адресом брокера выводит
`tripgoctl connect`. После обработки lag должен стать равен нулю.

## Архитектура

```text
cmd/trip-service -> config + container
container -> конкретные реализации зависимостей

http/trip/{create,get,finish} -> интерфейс usecase -> model/domain
grpc/trip -> те же usecase -> model/domain
consumer/tripcommands -> create.Command -> create.Usecase + inbox
usecase/trip/{create,get,finish} -> интерфейсы repository, txManager, clock, events
repository/trip -> model/domain + PostgreSQL/transaction
infra/{postgres,telemetry} -> pgx, OpenTelemetry, slog
```

У каждого действия есть отдельный HTTP-пакет и usecase. Неэкспортируемые
интерфейсы лежат в `contract.go` того пакета, который их использует.
Например, `usecase/trip/create` нужны только создание поездки, запись истории
и транзакция. HTTP-хендлер работает через интерфейс своего usecase.
gRPC-хендлеры преобразуют protobuf в доменные типы и вызывают те же сценарии.

`container.New(ctx, cfg)` создаёт пул БД, репозитории, менеджер транзакций,
телеметрию, usecase, хендлеры и сервер. В `main` остались чтение настроек,
вызов контейнера, запуск сервера и обработка SIGINT/SIGTERM. Зависимости
передаются явно. Глобальных логгеров и OTel-провайдеров нет.

Правила `depguard` запрещают инфраструктурные и транспортные импорты
в домене. В usecase нельзя импортировать HTTP, pgx, squirrel и API.
HTTP-пакеты не обращаются напрямую к инфраструктуре и репозиториям.

В `domain/trip` находятся модель поездки, валидация и метод `Finish`.
Пакет `model` содержит алиасы доменных типов и структуру записи истории.
Так модель с методом перехода состояния не приходится дублировать.
У `ValidationError` есть поле, причина и исходная ошибка, доступная через
`Unwrap`. Ошибки оборачиваются с `%w`, а `http/domainerror.Problem`
переводит их в HTTP-ответ через `errors.Is` и `errors.As`.

Общая HTTP-логика вынесена в `http/respond`,
`http/response` и `http/routing`. Они отвечают за запись ответов, буферизацию
и маршрутизацию. В `http/trip/convert` доменная поездка переводится
в OpenAPI-ответ для всех трёх хендлеров.

### Транзакции и параллельные запросы

Поездка и её история записываются в одной транзакции `Read Committed`.
Менеджер сохраняет транзакцию в контексте, и оба репозитория используют
её вместо пула. Вложенный `Do` для того же пула берёт текущую транзакцию.
При ошибке, отмене контекста или панике выполняется rollback с отдельным
ограниченным контекстом. После rollback паника передаётся в HTTP Recover.

Частичный уникальный индекс из первой работы не даёт создать две активные
поездки одному водителю. В `ErrDriverBusy` переводится только нарушение
этого индекса.

Для завершения usecase вызывает `Trip.Finish`. Репозиторий выполняет
`UPDATE ... WHERE status = 'active' RETURNING ...`. Это защищает от
повторного завершения и второй записи истории при параллельных запросах.

## Проверки

| Команда | Что делает |
|---|---|
| `make generate` | Генерирует protobuf, OpenAPI и gomock. Версии Go-плагинов закреплены в `go.mod` |
| `make lint` | Запускает обязательные линтеры курса, gofumpt и gci |
| `make test` | Запускает все unit-тесты с `-race`, затем считает покрытие domain/usecase |
| `make test-integration` | Проверяет PostgreSQL и Redpanda с `-race`, тегом `integration` и `-count=2` |

`make test` выводит покрытие каждого доменного пакета и usecase, затем общий
результат через `go tool cover`. Моки создаются через `go:generate` рядом
с кодом в `mocks_test.go`. Для unit-тестов БД и коллектор не нужны.

Интеграционные тесты берут `DATABASE_URL` из окружения TripGo. Каждый тест
создаёт схему со случайным именем, применяет исходные миграции и удаляет
схему через `t.Cleanup`. Таблицы приложения при этом не очищаются.
Сценарии Kafka используют временные топики и группы в том же брокере.

Тесты проверяют сохранение и чтение поездки, историю, доменные ошибки,
параллельные создание и завершение, вложенные транзакции. Полный откат
двух таблиц проверяется при ошибке второго INSERT, ошибке после двух
успешных INSERT, панике и отмене контекста.

`make migrate-down` откатывает последнюю миграцию и удаляет её таблицу.

## Логи, трейсы и метрики

Middleware вызываются в таком порядке

```text
Recover -> Tracing -> Logging -> Metrics -> chi router
```

`otelhttp` создаёт серверный спан и читает W3C `traceparent`. Перед вызовом
хендлера `chi.Match` определяет шаблон маршрута. Поэтому в имени спана,
логах и метриках нет UUID поездки. Для неизвестного пути используется
`unmatched`.

Recover запускает хендлер с буфером ответа. Если происходит паника, тело
и заголовки сбрасываются и заменяются на `500 internal_error`. Готовый ответ
проходит через Metrics, Logging и Tracing до завершения спана. Даже если
хендлер уже вызвал `WriteHeader` или `Write`, клиент получит 500, и тот же
статус попадёт в лог, метрику и трейс. Стектрейс записывается в единственный
лог `request handled`. Счётчик активных запросов уменьшается и при панике.

На каждый запрос пишется одна JSON-запись `request handled` с методом,
шаблоном маршрута, статусом и длительностью. Для 2xx и 4xx используется
уровень Info, для 5xx используется Error. Внутренняя ошибка добавляется
в эту запись один раз. Бизнес-события логируются в usecase после commit.
Обёртка `slog.Handler` берёт `trace_id` и `span_id` из контекста. Вне спана
эти поля пустые. Тела запросов и ответов в логи не пишутся.

`otelpgx` подключён к пулу и создаёт спан на каждый SQL-запрос.
Код в `infra/postgres` добавляет операцию, имя таблицы, SQLSTATE для ошибки
и гистограмму длительности. Набор операций и таблиц ограничен.
SQL и параметры не экспортируются. Для `BEGIN`, `COMMIT` и `ROLLBACK`
коллекция пустая, так как они не относятся к одной таблице.
Репозитории не импортируют OpenTelemetry.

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

Границы HTTP- и SQL-гистограмм подобраны для коротких операций.
Встроенные HTTP/SQL-метрики инструментаторов отключены локальным noop meter,
чтобы одни измерения не дублировались с разными лейблами. SDK-провайдеры
передаются явно. Gauge читает число активных поездок из БД, поэтому после
перезапуска процесса значение сохраняется. Бизнес-счётчики растут после commit.

Трейсы и метрики отправляются по OTLP HTTP/protobuf или gRPC. Недоступный
коллектор не мешает запуску и обработке запросов. gRPC переносит W3C TraceContext
в metadata, Kafka через заголовки записи. Producer и consumer создают спаны
`publish` и `consume`, запросы PostgreSQL наследуют контекст команды.

При остановке закрываются подписки на координаты, а HTTP и gRPC перестают
принимать новые запросы и завершают текущие вызовы. Затем останавливаются
фоновые задачи. Consumer заканчивает начатые сообщения и коммитит их оффсеты.
В конце закрываются клиенты, телеметрия и БД. На все этапы действует один
`SHUTDOWN_TIMEOUT`.

В Grafana можно импортировать [дашборд](deploy/grafana/trip-service.json)
через Dashboards, New, Import. Он использует источник `prometheus`
из окружения курса. На нём видны запросы и статусы, p95, бизнес-счётчики,
время SQL-запросов и число активных запросов и поездок.
Prometheus заменяет точки в именах метрик подчёркиваниями, добавляет единицы
и суффиксы. Например, получаются `http_server_request_duration_seconds_bucket`
и `tripgo_trips_created_total`.

## Настройки

Переменные и примеры значений для локального запуска находятся в `.env.example`.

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
| `PUSH_GRPC_ADDR`, `PUSH_REQUEST_TIMEOUT` | адрес Push Service и таймаут одного вызова |
| `BROKER_BROKERS` | адреса брокеров через запятую |
| `TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC` | топики событий, команд и DLQ |
| `CONSUMER_GROUP` | группа потребителей команд |

При запуске проверяются обязательные настройки, положительные таймауты HTTP
и БД, а также `SHUTDOWN_TIMEOUT`. Параметры экспортёров и sampler читает
SDK OpenTelemetry. Для своего окружения нужно подставить адреса
из `tripgoctl connect` вместо примеров в `.env.example`.
