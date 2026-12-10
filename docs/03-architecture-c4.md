# Архитектура решения и интеграции

Основа: [Допущения и вопросы](00-brief-and-assumptions.md), [Бизнес-требования](01-business-requirements.md), [Use Cases](use-cases.md), [Функциональные требования](functional-requirements.md), [Процессы и состояния](02-processes-and-states.md), [Пограничные ситуации](edge-cases.md), а также архитектурные решения в [docs/adr/](adr/README.md).

---

## 1. C4 Level 1 (System Context)

Диаграмма контекста показывает место системы `Auto-Refund & Compensation Engine` среди сервисов компании, акторов и границы между первой версией (`v1 / MVP`) и следующей итерацией (`v2`). Исходник: [c4-context.drawio](../diagrams/c4-context.drawio).

![C4 Level 1: System Context](../diagrams/c4-context.svg)

### Участники и границы системы

Акторы (`Person`):
- Пользователь подаёт заявку на недовоз через мобильное приложение, проверяет статус и получает push-уведомления о решении и выплате.
- Оператор поддержки L2 разбирает эскалированные заявки в `MANUAL_REVIEW`, одобряет или отклоняет их с обязательной причиной (`BR-24`) и проверяет 5% выборочного аудита (`A-22`).

Смежные системы первой версии (`v1 / MVP`):
- `Mobile App / API Gateway` принимает клиентские запросы (`POST`/`GET /api/v1/claims`), терминирует TLS, проверяет JWT и передаёт заголовки `X-User-ID` и `Idempotency-Key`.
- `Order Service` отдаёт статус `DELIVERED`, время доставки и состав чека со скидками и способами оплаты (`FR-05`, `A-19`).
- `Antifraud Service` рассчитывает `Trust Score` (`0–100`) с таймаутом `2 000 мс` без повторных попыток ([ADR-001](adr/ADR-001-antifraud-sync-vs-async.md), [ADR-005](adr/ADR-005-antifraud-degradation-policy.md)).
- `Payment Service` (Платёжный шлюз) выполняет частичный возврат на карту (`POST /v1/refunds`), отвечает на сверки раз в `15 минут` (`BR-21`) и присылает подписанный HMAC-вебхук.
- `Loyalty Service` начисляет баллы `1:1` при сплит-оплате и полной оплате баллами (`BR-09`, `BR-10`).
- `Support CRM (L2)` забирает события эскалации из Kafka и передаёт решение оператора (`POST /internal/v1/claims/{id}/decision`).
- `Notification Service` доставляет пользователю push-уведомления и дедуплицирует их по `event_id` (`FR-17`).

Контур второй очереди (`v2`, вне границ MVP по `A-06`):
- `Logistics Service` и `Promo Service` (`Should`, поток `FL-02` / `COURIER_DELAY`) выпускают промокод `10%` до `1 000 ₽` за опоздание доставки более `30 минут` без создания `Claim` (`BR-29`) и без скоринга (`BR-27`).
- `Object Storage (S3 / MinIO)` (`Could`, `QUALITY_ISSUE`) хранит фотографии по Presigned URL после включения жалоб на качество (в `v1` фото для `MISSING_ITEM` и `ORDER_NOT_RECEIVED` не требуется по `BR-04`).

## 2. C4 Level 2 (Containers)

Диаграмма контейнеров раскрывает внутреннее устройство `Auto-Refund & Compensation Engine`, разделение синхронного приёма и фоновых воркеров ([ADR-002](adr/ADR-002-sla-and-latency-budget.md)), доставку событий через `Outbox Relay` ([ADR-003](adr/ADR-003-outbox-relay-polling-vs-cdc.md)) и контур топиков `Apache Kafka`. Исходник: [c4-containers.drawio](../diagrams/c4-containers.drawio).

![C4 Level 2: Containers](../diagrams/c4-containers.svg)

### Контейнеры внутри границы системы

1. `Compensation API` (`Backend REST Service`) принимает клиентские запросы `POST /api/v1/claims` и `GET /api/v1/claims/{id}` через `API Gateway`, решения L2 от `Support CRM` и подписанные вебхуки `Payment Service`. На входе проверяет пилот (`BR-19`), дубли в БД ([ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)), запрашивает `Order Service` (`150 мс`, макс. `1` ретрай `30 мс`) и фиксирует заявку в `CREATED` в пределах `SLA p99 <= 450 мс` ([ADR-002](adr/ADR-002-sla-and-latency-budget.md)).
2. `Background & Payout Workers` (`Worker Service`) ведёт внутренний конвейер `VALIDATION` → `SCORING` (`Antifraud Service` с таймаутом `2 000 мс` и Circuit Breaker по [ADR-001](adr/ADR-001-antifraud-sync-vs-async.md) и [ADR-005](adr/ADR-005-antifraud-degradation-policy.md)), атомарно резервирует месячный бюджет (`BR-16`), запускает выплаты в `Payment Service` и `Loyalty Service`. Отдельные фоновые задачи ведут повторы после банковских отказов (до `4` попыток по `BR-20`), сверку `PENDING`/`UNKNOWN` каждые `15 минут` (`BR-21`, `Q-22`), подбор застрявших `CREATED` и чтение топика опозданий `FL-02` в `v2`.
3. `PostgreSQL` (`claims_db`, PostgreSQL 16) хранит таблицы `claims`, `claim_items`, `payout_transactions`, `compensation_rules`, `claim_status_history`, `monthly_budgets` и `outbox_events`. Индексы и транзакционные ограничения БД защищают от гонок и повторных выплат ([ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)).
4. `Outbox Relay` (`Polling Worker`) раз в `500 мс` вычитывает необработанные записи `outbox_events` (`WHERE processed_at IS NULL`, `FOR UPDATE SKIP LOCKED`) и публикует их в `Apache Kafka` с гарантией at-least-once ([ADR-003](adr/ADR-003-outbox-relay-polling-vs-cdc.md)). Прямой связи между `PostgreSQL` и `Apache Kafka` нет.

### Внешний событийный контур (`Apache Kafka`)

Шина событий `Apache Kafka` вынесена за границу сервиса и разбита на три предметных топика:
- `notifications.user.push.v1` (ключ `user_id`): команды сервису уведомлений при `COMPLETED` и `REJECTED` (`T-03`, `T-10`, `T-16`, `T-17`).
- `support.escalation.created.v1` (ключ `order_id`): эскалации `MANUAL_REVIEW` в `Support CRM` с приоритетами `HIGH`, `NORMAL`, `LOW` ([ADR-005](adr/ADR-005-antifraud-degradation-policy.md)).
- `logistics.delivery.delayed.v1` (`v2 / Should`, ключ `order_id`): входящие события опоздания от `Logistics Service` для выпуска промокодов через `Promo Service` без создания `Claim`.

Все архитектурные компромиссы зафиксированы в реестре [docs/adr/](adr/README.md) (`ADR-001`–`ADR-005`).

---

## 3. Таблица интеграций

В таблице собраны синхронные и асинхронные взаимодействия `Compensation Service` с клиентским контуром, смежными сервисами и внутренним транспортом событий.

### Единая политика повторных попыток

Для фоновых идемпотентных HTTP-вызовов в проекте действует единая схема: до 3 повторов с Exponential Backoff + Jitter (`200 мс`, `600 мс`, `1 800 мс`) при таймауте, сетевом обрыве и кодах `429`, `502`, `503`, `504`.

Исключения:
1. На синхронном пути создания заявки (`POST /api/v1/claims`, SLA `p99 <= 450 мс`) допускается максимум 1 быстрый ретрай через `30 мс` к `Order Service` ([ADR-002](adr/ADR-002-sla-and-latency-budget.md)).
2. Для `Antifraud Service` повторы отключены (`0` ретраев), чтобы не умножать таймаут `2 000 мс` ([ADR-001](adr/ADR-001-antifraud-sync-vs-async.md), [ADR-005](adr/ADR-005-antifraud-degradation-policy.md)).
3. Для банковских отказов `Payment Service` (`FAILED`) действует `BR-20`: до 3 повторов после первого отказа (макс. 4 попытки) с тем же ключом идемпотентности.

События в `Apache Kafka` уходят только через Transactional Outbox: `Compensation Service` → таблица `outbox_events` в `PostgreSQL` → `Outbox Relay` (polling `500 мс`, [ADR-003](adr/ADR-003-outbox-relay-polling-vs-cdc.md)) → `Apache Kafka`.

| Смежная система / компонент | Версия | Направление | Протокол / паттерн | Таймаут | Политика ретраев | Поведение при отказе |
|---|---|---|---|---|---|---|
| `Mobile App / API Gateway` | v1 (MVP) | Входящий → | `REST HTTPS`, JWT (`Authorization`), `X-User-ID`, `Idempotency-Key` (`POST /api/v1/claims`, `GET /api/v1/claims/{id}`) | `1 000 мс` на `POST` (`p99 <= 450 мс`), `500 мс` на `GET` (`p99 <= 150 мс`) | Клиент повторяет `POST` с тем же `Idempotency-Key` при обрыве связи или `503`/`504` (`EC-11`). `GET` идемпотентен | `400`/`403`/`422` при ошибке синтаксиса или правил `DR-01`–`DR-04`. Повтор ключа с другим телом возвращает ошибку ([ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)). Дубль по `order_id` возвращает статус существующей заявки (`BR-03`). При недоступности сервиса возвращает `503` с `Retry-After` |
| `Order Service` *(входная проверка `DR-02`, `DR-04`)* | v1 (MVP) | ← Исходящий | `REST HTTPS (Sync)`, `GET /internal/v1/orders/{order_id}` (`FR-05`, `A-19`) | `150 мс` (connect + read) | Максимум `1` быстрый ретрай через `30 мс` при сетевом сбое или `502`–`504` ([ADR-002](adr/ADR-002-sla-and-latency-budget.md)) | Клиент получает `503 Service Unavailable` с `Retry-After`. `Claim` не создаётся, так как приём без проверки `DELIVERED` и срока `86 400 с` запрещён (`BR-01`, `BR-02`) |
| `Order Service` *(фоновая проверка состава `VALIDATION`, `T-02`)* | v1 (MVP) | ← Исходящий | `REST HTTPS (Sync в фоне)`, `GET /internal/v1/orders/{order_id}` (`FR-05`, `FR-06`) | `500 мс` | До `3` повторов (Exponential Backoff + Jitter: `200`, `600`, `1 800 мс`) | При исчерпании попыток заявка остаётся в `VALIDATION` для отложенного повтора планировщиком и поднимает алерт в мониторинге при превышении целевого времени |
| `Antifraud Service` | v1 (MVP) | ← Исходящий | `REST HTTPS (Sync в фоне)`, `POST /internal/v1/scoring` (`ADR-001`, вызов по `BR-15`, `FR-09`, `FR-10`) | `2 000 мс` (`A-04`, `BR-13`) | `0` ретраев | Срабатывает Circuit Breaker (`50%` сбоев за `30 с` → `OPEN` на `30 с`). Заявка переходит в `MANUAL_REVIEW` (`T-07`, `EC-16`, `BR-13`) с приоритетом в `support.escalation.created.v1` ([ADR-005](adr/ADR-005-antifraud-degradation-policy.md)) |
| `Payment Service` *(инициация и опрос)* | v1 (MVP) | ← Исходящий | `REST HTTPS`: `POST /v1/refunds` (`202 Accepted`) и `GET /v1/refunds/{id}` (`FR-14`–`FR-16`) | `1 000 мс` | 1. Сетевые/`5xx`: до `3` повторов (`200`, `600`, `1 800 мс`) с тем же `gateway_idempotency_key`. 2. Отказ `FAILED` (`PAYOUT_FAILED`, `T-11`): до `3` повторов после 1-го отказа (макс. `4` попытки, `BR-20`, `T-13`). 3. `PENDING`/`UNKNOWN`: опрос каждые `15 мин` до `max_poll_attempts` (`BR-21`, `Q-22`, `T-09`) | При исчерпании сетевых повторов `POST` новая выплата не создаётся, заявка остаётся в `PAYOUT_IN_PROGRESS` для сверки. После `4` отказов `FAILED` (`T-14`) или исчерпания лимита сверок (`T-12`) переходит в `MANUAL_REVIEW`. Повторную выплату блокирует partial unique index (`BR-22`, [ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)) |
| `Payment Service` *(вебхук результата)* | v1 (MVP) | Входящий → | `HTTPS Webhook`, `POST /webhooks/v1/payments/refund-result` (`HMAC-SHA256`, `timestamp`, `event_id`, `A-12`, `EC-19`, `EC-20`) | `1 000 мс` (целевой `p99 <= 200 мс`) | Повторы на стороне шлюза при ответе не `2xx`. Наш обработчик идемпотентен: дубли (`EC-19`) подтверждаются `200 OK` без повторных эффектов | Неверная подпись или просроченный timestamp (`EC-20`) дают `401`/`403` с записью в журнал аудита. Ранний вебхук до сохранения транзакции (`T-08`) получает `503` для повтора шлюзом. Потеря вебхука компенсируется опросом каждые `15 минут` (`BR-21`). Поздний `SUCCESS` в `MANUAL_REVIEW` закрывает заявку в `COMPLETED` (`T-17`) |
| `Loyalty Service` | v1 (MVP) | ← Исходящий | `REST HTTPS`, начисление баллов `1:1` при сплит/бонусной оплате (`BR-09`, `BR-10`, `UC-01`, `UC-03`) с `gateway_idempotency_key` | `500 мс` | До `3` сетевых повторов (`200`, `600`, `1 800 мс` + Jitter) с тем же ключом. При статусе `FAILED` (`T-11`) до `3` повторов (`T-13`, макс. `4` попытки) | После исчерпания попыток или при отказе (`T-14`, `UC-03 E3`) заявка уходит в `MANUAL_REVIEW`. Дублирование транзакции `BONUS` блокирует partial unique index (`BR-22`, [ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)) |
| `Outbox Relay → Apache Kafka` *(внутренний транспорт)* | v1 (MVP) | PostgreSQL → Kafka | `Transactional Outbox (Polling 500 мс)` + `Kafka Producer` (`acks=all`, at-least-once, [ADR-003](adr/ADR-003-outbox-relay-polling-vs-cdc.md)) | `1 000 мс` на публикацию батча | Повтор отправки из `outbox_events` с backoff до подтверждения брокером и записи `processed_at` | При недоступности Kafka события лежат в `outbox_events` без потерь. Рост задержки сверх порога поднимает алерт |
| `Support CRM (L2)` *(эскалация тикета)* | v1 (MVP) | ← Исходящий | `Kafka (Async через Outbox Relay)`, топик `support.escalation.created.v1`, ключ `order_id` (`T-04`, `T-07`, `T-12`, `T-14`) | Управляется Outbox и Kafka (at-least-once) | На консьюмере CRM: до `3` повторов + дедупликация по `event_id`/`claim_id`, затем `support.escalation.created.dlq` | Сообщение в `.dlq` зажигает алерт. Заявка остаётся в `MANUAL_REVIEW` в `Compensation Service` и доступна операторам через API |
| `Support CRM (L2)` *(решение оператора)* | v1 (MVP) | Входящий → | `REST HTTPS (Sync)`, `POST /internal/v1/claims/{id}/decision` (`UC-03`, `FR-12`, `BR-23`, `BR-24`) | `1 000 мс` | Клиент CRM безопасно повторяет сетевые `5xx` и таймауты | Если заявка уже не в `MANUAL_REVIEW` (`COMPLETED`/`REJECTED`/`PAYOUT_IN_PROGRESS`), сервис отвечает `409 Conflict` (`UC-03 E1/E2`, `AC-06.4`). Отказ без причины (`BR-24`) возвращает `422` |
| `Notification Service` | v1 (MVP) | ← Исходящий | `Kafka (Async через Outbox Relay)`, топик `notifications.user.push.v1`, ключ `user_id` (`T-03`, `T-10`, `T-16`, `T-17`, `FR-17`) | Управляется Outbox и Kafka (at-least-once) | На консьюмере Notification: до `3` повторов + дедупликация по `event_id` (`FR-17`), затем `notifications.user.push.dlq` | Сбой пуша не откатывает статус `COMPLETED` или `REJECTED` и не отменяет выплату. Сбойное событие попадает в `.dlq` с алертом |
| `Logistics Service` | v2 (`Should`, `FL-02`, вне MVP) | Входящий → | `Kafka (Async)`, топик `logistics.delivery.delayed.v1`, ключ `order_id` (`UC-02`, `FR-18`, `Q-20`) | Управляется консьюмером Kafka (at-least-once) | На консьюмере `Compensation Service`: до `3` повторов + дедупликация по `event_id` и `order_id` (`BR-28`, `EC-24`), затем `logistics.delivery.delayed.dlq` | Повреждённые события уходят в `.dlq` с алертом. Поток не создаёт `Claim` (`BR-29`) и не вызывает `Antifraud Service` (`BR-27`, `A-30`) |
| `Promo Service` | v2 (`Should`, `FL-02`, вне MVP) | ← Исходящий | `REST HTTPS (Sync в фоне)`, выпуск промокода `10%` до `1 000 ₽` (`UC-02`, `BR-26`, `A-29`) с ключом по `order_id` | `500 мс` | До `3` повторов (`200`, `600`, `1 800 мс`), затем отложенный повтор или `logistics.delivery.delayed.dlq` (`UC-02 E1`) | Промокод не считается выданным до ответа `2xx` (`UC-02 E1`). Повторное событие опоздания не выдаёт второй промокод (`BR-28`), а месячный бюджет возвратов не тратится (`BR-31`) |
| `Object Storage (S3 / MinIO)` | v2 (`Could`, `QUALITY_ISSUE`, вне MVP) | Внешний upload / ← Исходящий | `HTTPS (Presigned URL)` + ключ `photo_s3_keys` (`BR-04`, `A-27`, `EC-15`) | `500 мс` (выдача URL / проверка метаданных) | До `2` повторов генерации ссылки. Клиент повторяет загрузку файла в S3 напрямую | В v1 фото не требуется (`MISSING_ITEM` и `ORDER_NOT_RECEIVED` по `BR-04`). Во 2-й итерации сбой генерации ссылки вернёт `503` до подачи заявки |

---

## 4. Бюджет задержек

По [ADR-002](adr/ADR-002-sla-and-latency-budget.md) конфликт между `SLA p99 <= 450 мс` и таймаутом `Antifraud Service` `2 000 мс` (`A-04`) решён разделением входного приёма и фоновой обработки:
- Запрос `POST /api/v1/claims` синхронно проходит входные проверки `DR-01`–`DR-04`, сохраняет `Claim` в статусе `CREATED` (`T-01`) и возвращает `202 Accepted`.
- Расчёт суммы (`VALIDATION`, `T-02`), синхронный вызов `Antifraud Service` (`SCORING`, `T-05`, таймаут `2 000 мс`), резервирование бюджета (`BR-16`) и выплата (`T-08`) идут в фоновом обработчике вне клиентского HTTP-ответа.

### 4.1. Синхронный путь создания заявки (`POST /api/v1/claims` → `202 Accepted`, статус `CREATED`)

Целевой SLA: `p95 <= 250 мс`, `p99 <= 450 мс` (общий deadline на API Gateway равен `1 000 мс`).

| Участник синхронного пути | Операция | Таймаут | Целевой `p99` | Вклад в SLA `450 мс` |
|---|---|---|---|---|
| `API Gateway` | TLS-терминация, проверка JWT, проксирование с `X-User-ID` | `1 000 мс` (deadline шлюза) | `30 мс` | `30 мс` (6,7%) |
| `Compensation API` (прикладная логика) | Десериализация, валидация схемы, проверка пилота (`BR-19`) и локального кэша выключателя (`BR-17`) | Внутренняя обработка | `20 мс` | `20 мс` (4,4%) |
| `PostgreSQL` (`claims_db`) чтение | Проверка `UNIQUE (user_id, idempotency_key)` и дубля по `UNIQUE (order_id)` (`BR-03`, `EC-11`, `EC-12`) | `100 мс` | `25 мс` | `25 мс` (5,6%) |
| `Order Service` (`GET /internal/v1/orders/{order_id}`) | Входная проверка статуса `DELIVERED` (`DR-02`) и срока `<= 86 400 с` (`DR-04`) | `150 мс` (+ до `1` быстрого ретрая через `30 мс`, worst-case `330 мс`) | `120 мс` | `120 мс` (26,7%) |
| `PostgreSQL` (`claims_db`) запись TX | `INSERT` в `claims` (`CREATED`) и `claim_status_history` (`T-01`) | `150 мс` | `45 мс` | `45 мс` (10,0%) |
| Резерв бюджета | Запас на сетевой джиттер, GC, корреляцию хвостов и редкий `1`-й ретрай `Order Service` | — | — | `210 мс` (46,7%) |
| **ИТОГО синхронный путь `POST /api/v1/claims`** | **Ответ `202 Accepted` (`CREATED`)** | **Deadline шлюза: `1 000 мс`** | **`240 мс` (сумма шагов)** | **`450 мс` (`100%`)** |

Контрольная проверка для worst-case с 1 ретраем `Order Service`: `30 + 20 + 25 + 330 (150 + 30 + 150) + 45 = 450 мс`. Единичный сбой и быстрый повтор укладываются в предел `450 мс`. При отказе обеих попыток `Order Service` сервис сразу возвращает `503 Service Unavailable`.

### 4.2. Контуры вне синхронного ответа `POST /api/v1/claims` (справочно)

| Контур / операция | Участники | Таймауты | Целевые показатели |
|---|---|---|---|
| **Чтение статуса** (`GET /api/v1/claims/{id}`) | `API Gateway` + `Compensation API` + `PostgreSQL` | БД `100 мс`, шлюз `500 мс` | `p99 <= 150 мс` |
| **Внутреннее авто-решение (`Time-to-decision` авто-ветки)** | `Compensation Service` + `Order Service` (`VALIDATION`, до `3` фоновых ретраев) + `PostgreSQL` (резерв бюджета `BR-16`) + `Antifraud Service` (`0` ретраев) | `Order Service`: `500 мс`. `Antifraud Service`: `2 000 мс` (`A-04`) | `p95 <= 1 000 мс`, `p99 <= 2 500 мс` (при таймауте антифрода до `~2,6 с` в `MANUAL_REVIEW`, при `OPEN` Circuit Breaker меньше `50 мс`) |
| **Выплата и уведомление (`Time-to-payout`)** | `Payment Service` (`202` + webhook / опрос каждые `15 мин`) + `Loyalty Service` + `Outbox Relay` (`500 мс`) + `Kafka` | `Payment`: `1 000 мс`. `Loyalty`: `500 мс`. `Outbox`: `1 000 мс` | Зависит от банка: от секунд по вебхуку до циклов сверки по `15 мин` до `max_poll_attempts` (`Q-22`) |