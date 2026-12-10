# Диаграммы взаимодействия (Sequence Diagrams)

Основа: [Архитектура и таблица интеграций](03-architecture-c4.md), [ADR-001–ADR-005](adr/README.md), [Процессы и состояния](02-processes-and-states.md), [Бизнес-требования](01-business-requirements.md), [Пограничные ситуации](edge-cases.md).

Документ описывает базовый паттерн доставки событий через Transactional Outbox и четыре сценария первой версии (`v1 / MVP`, потоки `FL-01` и `FL-03`) в нотации Mermaid `sequenceDiagram`:
0. Базовый паттерн доставки событий в `Apache Kafka` через `Outbox Relay` ([ADR-003](adr/ADR-003-outbox-relay-polling-vs-cdc.md)).
1. Автоматический возврат (Happy Path) от входных проверок `DR-01`–`DR-04` до закрытия заявки в `COMPLETED` и push-уведомления.
2. Передача на ручной разбор (`MANUAL_REVIEW`) при отказе автоматики, высоком риске или деградации `Antifraud Service` ([ADR-005](adr/ADR-005-antifraud-degradation-policy.md)) и решение оператора L2.
3. Обработка дублирующих и внепорядковых вебхуков от `Payment Service`.
4. Принудительная сверка по таймеру `15 минут`, повторы при отказах банка (`BR-20`) и эскалация после лимита сверок (`BR-21`, `Q-22`).

Интеграции второй очереди `v2` (`Logistics Service` и `Promo Service` для потока `FL-02 / COURIER_DELAY` без создания `Claim` и без скоринга по `BR-27` и `BR-29`, а также `Object Storage S3 / MinIO` для `QUALITY_ISSUE` по `BR-04`) выведены на схемы C4 в [03-architecture-c4.md](03-architecture-c4.md) и в `v1`-сценарии не входят.

---

## 0. Базовый паттерн: доставка событий через Transactional Outbox (`ADR-003`)

Все исходящие события в `Apache Kafka` (`notifications.user.push.v1` и `support.escalation.created.v1`) сначала записываются в `outbox_events` внутри локальной транзакции `PostgreSQL`. Отдельный воркер `Outbox Relay` каждые `500 мс` вычитывает строки с `processed_at IS NULL`, синхронно дожидается подтверждения брокера (`acks=all`) и отмечает запись обработанной. Консьюмеры обязаны дедуплицировать события по `event_id` (`FR-17`, `EC-19`).

```mermaid
sequenceDiagram
    autonumber
    box Compensation Service
        participant DB as PostgreSQL (claims_db)
        participant Outbox as Outbox Relay
    end
    participant Kafka as Apache Kafka
    participant Consumer as Notification / Support CRM
    participant Target as Mobile App / Оператор L2

    loop Polling каждые 500 мс
        Outbox->>+DB: SELECT ... FROM outbox_events<br/>WHERE processed_at IS NULL<br/>FOR UPDATE SKIP LOCKED
        DB-->>-Outbox: Батч событий (до 100 записей)

        opt Батч не пуст
            loop Для каждого события
                Outbox->>Kafka: Publish event<br/>(topic, partition_key, acks=all)
                alt Брокер подтвердил запись
                    Kafka-->>Outbox: ACK (offset зафиксирован)
                    Outbox->>+DB: UPDATE outbox_events<br/>SET processed_at = NOW()
                    DB-->>-Outbox: OK
                else Ошибка или таймаут брокера
                    Kafka--xOutbox: NACK / Timeout
                    Note over Outbox,DB: processed_at остаётся NULL,<br/>повтор в следующем цикле с backoff
                end
            end
        end
    end

    Kafka-)Consumer: Доставка события (at-least-once)
    activate Consumer
    Consumer->>Consumer: Дедупликация по event_id<br/>(FR-17, EC-19)
    alt Валидное новое событие
        Consumer-)Target: Push клиенту (FR-17)<br/>или тикет L2 в CRM (AC-06.1)
    else Сбой обработки после 3 повторов
        Consumer->>Kafka: Публикация в *.dlq + алерт
    end
    deactivate Consumer
```

---

## 1. Сценарий 1: Happy Path (автовозврат по `MISSING_ITEM`)

Синхронный запрос `POST /api/v1/claims` проходит входные проверки `DR-01`–`DR-04`, фиксирует заявку в статусе `CREATED` (`T-01`) и возвращает `202 Accepted` в пределах `SLA p99 <= 450 мс` ([ADR-002](adr/ADR-002-sla-and-latency-budget.md)). Фотография для `MISSING_ITEM` не требуется (`BR-04`).

Дальше `Background Workers` подбирает заявку (`CREATED` → `VALIDATION`, `T-02`), получает полный чек из `Order Service`, рассчитывает сумму возврата, резервирует бюджет (`BR-16`), вызывает `Antifraud Service` (`SCORING`, `T-05`, [ADR-001](adr/ADR-001-antifraud-sync-vs-async.md)) и создаёт необходимые записи `payout_transactions` (`CARD` и/или `BONUS` по `BR-09`, `BR-10`). После подтверждения всех транзакций заявка переходит в `COMPLETED` (`T-10`).

```mermaid
sequenceDiagram
    autonumber
    participant Client as Mobile App
    participant GW as API Gateway
    box Compensation Service
        participant API as Compensation API
        participant DB as PostgreSQL (claims_db)
        participant Workers as Background Workers
        participant Outbox as Outbox Relay
    end
    participant Order as Order Service
    participant AF as Antifraud Service
    participant Pay as Payment Service
    participant Loyalty as Loyalty Service
    participant Kafka as Apache Kafka
    participant Notif as Notification Service

    Note over Client,DB: 1. Синхронный приём заявки (SLA p99 <= 450 мс, ADR-002)
    Client->>+GW: POST /api/v1/claims<br/>(MISSING_ITEM, без фото, Idempotency-Key)
    GW->>+API: Проксирует с JWT, X-User-ID<br/>(deadline шлюза 1 000 мс)
    API->>API: Проверка пилота 10% (DR-01)<br/>и кэша выключателя (BR-17)
    API->>+DB: Проверка (user_id, idempotency_key),<br/>request_hash и order_id (timeout 100 мс)
    DB-->>-API: Ключ новый, заявки по order_id нет
    API->>+Order: GET /internal/v1/orders/{order_id}<br/>(status, delivered_at, 150 мс, 1 ретрай 30 мс)
    Order-->>-API: 200 OK (DELIVERED, <= 86 400 с)
    API->>+DB: TX INSERT claims (CREATED),<br/>claim_items, history T-01 (timeout 150 мс)
    DB-->>-API: COMMIT
    API-->>-GW: 202 Accepted (claim_id, status=CREATED)
    GW-->>-Client: 202 Accepted (заявка принята, AC-01.1)
    Note over Client,Order: Отказ DR-01..DR-04 возвращает 4xx/503.<br/>Числа на стрелках — hard-таймауты, p99-бюджет = 240+210 мс (ADR-002)

    Note over DB,Loyalty: 2. Фоновая обработка: валидация, скоринг и запуск выплат
    Workers->>+DB: Очередь / polling claims<br/>WHERE status=CREATED (FOR UPDATE SKIP LOCKED)
    DB-->>-Workers: Заявка CREATED
    Workers->>+DB: TX CREATED -> VALIDATION (T-02)
    DB-->>-Workers: COMMIT
    Workers->>+Order: GET /internal/v1/orders/{order_id}<br/>(полный состав, скидки, оплаты, 500 мс)
    Order-->>-Workers: 200 OK (позиции, скидка, карта/баллы)
    Workers->>Workers: Расчёт возврата со скидкой, <= 1 500 ₽<br/>(BR-05..BR-08, BR-11)
    Workers->>+DB: TX резерв monthly_budgets (BR-16)<br/>и переход VALIDATION -> SCORING (T-05)
    DB-->>-Workers: COMMIT
    Workers->>+AF: POST /internal/v1/scoring<br/>(timeout 2 000 мс, 0 ретраев, ADR-001)
    AF-->>-Workers: 200 OK (trust_score >= 60, BR-12)
    Workers->>+DB: TX SCORING -> AUTO_APPROVED (T-06)
    DB-->>-Workers: COMMIT
    Workers->>+DB: TX AUTO_APPROVED -> PAYOUT_IN_PROGRESS (T-08)<br/>и INSERT payout_transactions PENDING (CARD и/или BONUS)
    DB-->>-Workers: COMMIT

    opt Возврат включает карту (BR-09)
        Workers->>+Pay: POST /v1/refunds с gateway_idempotency_key<br/>(1 000 мс, до 3 сетевых ретраев)
        Pay-->>-Workers: 202 Accepted (external_gateway_id)
        Workers->>+DB: TX UPDATE payout CARD<br/>(external_gateway_id, next_poll_at = NOW() + 15 мин)
        DB-->>-Workers: COMMIT
    end

    opt Возврат включает баллы: сплит или 100% баллы (BR-09, BR-10)
        Workers->>+Loyalty: POST начисление баллов 1:1<br/>с gateway_idempotency_key (500 мс, до 3 ретраев)
        Loyalty-->>-Workers: 200 OK
        Workers->>+DB: TX UPDATE payout BONUS -> SUCCESS
        DB-->>-Workers: COMMIT
    end

    par Фоновый опрос статуса экраном приложения (SLA p99 <= 150 мс)
        loop Периодический опрос с открытого экрана
            Client->>+GW: GET /api/v1/claims/{id} (timeout 500 мс)
            GW->>+API: Проксирует GET с X-User-ID
            API->>+DB: SELECT status FROM claims (100 мс)
            DB-->>-API: Текущий статус (например PAYOUT_IN_PROGRESS)
            API-->>-GW: 200 OK
            GW-->>-Client: 200 OK
        end
    and Завершение выплаты и уведомление
        alt Возврат включает карту (ожидание вебхука от Pay)
            Pay->>+API: POST /webhooks/v1/payments/refund-result<br/>(SUCCESS, event_id, X-Signature, X-Timestamp)
            API->>API: Проверка HMAC-SHA256 и timestamp (EC-20)
            API->>+DB: TX UPDATE payout CARD -> SUCCESS.<br/>Если все выплаты == SUCCESS: claims -> COMPLETED (T-10)<br/>и INSERT outbox_events (notifications.user.push.v1)
            DB-->>-API: COMMIT
            API-->>-Pay: 200 OK
        else 100% оплата баллами (Pay не вызывался)
            Workers->>+DB: TX проверка BONUS == SUCCESS,<br/>claims -> COMPLETED (T-10) и INSERT outbox_events
            DB-->>-Workers: COMMIT
        end

        Outbox->>+DB: Polling outbox_events (500 мс, SKIP LOCKED)
        DB-->>-Outbox: Событие notifications.user.push.v1
        Outbox->>+Kafka: Publish (key=user_id, acks=all)
        Kafka-->>-Outbox: ACK
        Outbox->>+DB: UPDATE outbox_events SET processed_at = NOW()
        DB-->>-Outbox: OK
        Kafka-)Notif: Чтение (дедуп event_id, .dlq — см. Сценарий 0)
        Notif-)Client: Push о зачислении компенсации (AC-05.1)
    end
```

---

## 2. Сценарий 2: Fallback (эскалация в L2 и решение оператора)

Заявка уже принята в `CREATED` (`POST /api/v1/claims` → `202 Accepted`) и переведена в `VALIDATION` (`T-02`). Автоматическая выплата останавливается и переходит в `MANUAL_REVIEW` при срабатывании одного из условий до скоринга (`T-04`, без вызова `Antifraud Service` по `BR-15`) или на этапе `SCORING` (`T-07`, политика деградации по [ADR-005](adr/ADR-005-antifraud-degradation-policy.md)).

При одобрении оператором (`T-15`) `Compensation API` переводит заявку в `PAYOUT_IN_PROGRESS` и создаёт транзакции (`CARD` и/или `BONUS` по сохранённому расчёту из `VALIDATION`), а `Background Workers` вычитывает готовые `PENDING`-задачи и отправляет их во внешние шлюзы. Доставка событий в `Support CRM` и `Notification Service` идёт через `Outbox Relay` (Сценарий 0).

```mermaid
sequenceDiagram
    autonumber
    actor L2 as Оператор поддержки L2
    participant CRM as Support CRM L2
    box Compensation Service
        participant API as Compensation API
        participant DB as PostgreSQL (claims_db)
        participant Workers as Background Workers
    end
    participant Order as Order Service
    participant AF as Antifraud Service
    participant Pay as Payment Service
    participant Loyalty as Loyalty Service
    participant Notif as Notification Service
    participant Client as Mobile App

    Note over DB,Order: Заявка перешла CREATED -> VALIDATION (T-02)
    Workers->>+Order: GET /internal/v1/orders/{order_id}<br/>(500 мс, до 3 ретраев 200/600/1800 мс)
    Order-->>-Workers: 200 OK (состав, скидки, оплаты)

    opt Автоматический конвейер (ранний выход при эскалации в MANUAL_REVIEW)
        break Отказ до скоринга (T-04): сумма > 1 500 ₽ / ORDER_NOT_RECEIVED / выключатель / нет бюджета
            Workers->>+DB: TX UPDATE claims=MANUAL_REVIEW (priority),<br/>history T-04 + INSERT outbox_events (support.escalation.created.v1)
            DB-->>-Workers: COMMIT
        end

        Workers->>+DB: TX резерв monthly_budgets (BR-16)<br/>и переход VALIDATION -> SCORING (T-05)
        DB-->>-Workers: COMMIT

        break Circuit Breaker OPEN (>= 50% сбоев за 30 с, блокировка 30 с, ADR-005)
            Workers->>Workers: Немедленный отказ без ожидания 2 000 мс
            Workers->>+DB: TX возврат резерва бюджета, SCORING -> MANUAL_REVIEW (T-07)<br/>и INSERT outbox_events (priority NORMAL/LOW)
            DB-->>-Workers: COMMIT
        end

        Workers->>AF: POST /internal/v1/scoring<br/>(timeout 2 000 мс, 0 ретраев, ADR-001)
        alt Таймаут > 2 000 мс или ошибка 5xx (BR-13, EC-16)
            AF--xWorkers: Timeout > 2 000 мс (или 5xx Error)
            Workers->>Workers: Учёт сбоя в Circuit Breaker
            Workers->>+DB: TX возврат резерва бюджета, SCORING -> MANUAL_REVIEW (T-07)<br/>и INSERT outbox_events (priority NORMAL/LOW)
            DB-->>-Workers: COMMIT
        else Низкий Trust Score < 60 (BR-12)
            AF-->>Workers: 200 OK (trust_score < 60)
            Workers->>+DB: TX возврат резерва бюджета, SCORING -> MANUAL_REVIEW (T-07)<br/>и INSERT outbox_events (priority HIGH)
            DB-->>-Workers: COMMIT
        end
    end

    Note over CRM,DB: REF -> Сценарий 0: доставка support.escalation.created.v1 в Support CRM L2
    CRM-)L2: Карточка тикета в очереди<br/>(причина, чек, расчёт, приоритет, AC-06.1)
    L2->>+CRM: Фиксация решения по заявке (UC-03)
    CRM->>+API: POST /internal/v1/claims/{id}/decision<br/>(REST Sync, timeout 1 000 мс)
    API->>+DB: TX SELECT claim, payout_transactions FOR UPDATE
    DB-->>-API: Статус заявки и активные транзакции

    alt Конфликт состояния: заявка не в MANUAL_REVIEW или уже есть выплата (AC-06.4)
        API-->>-CRM: 409 Conflict (ROLLBACK)
        deactivate CRM
    else Ошибка валидации: отказ без указания причины (BR-24)
        API-->>CRM: 422 Unprocessable Entity (ROLLBACK)
    else Оператор одобрил компенсацию (T-15, BR-23)
        API->>+DB: TX чтение расчёта из claims_db (VALIDATION),<br/>INSERT payout_transactions PENDING (CARD и/или BONUS),<br/>claims -> PAYOUT_IN_PROGRESS, history T-15
        DB-->>-API: COMMIT
        API-->>CRM: 200 OK

        Workers->>+DB: Polling payout_transactions<br/>WHERE status=PENDING (SKIP LOCKED)
        DB-->>-Workers: Задачи выплаты (CARD и/или BONUS)

        opt В расчёте есть возврат на карту (BR-09)
            Workers->>+Pay: POST /v1/refunds с gateway_idempotency_key<br/>(1 000 мс, до 3 сетевых ретраев)
            Pay-->>-Workers: 202 Accepted (external_gateway_id)
            Workers->>+DB: TX UPDATE payout CARD<br/>(external_gateway_id, next_poll_at = NOW() + 15 мин)
            DB-->>-Workers: COMMIT
        end

        opt В расчёте есть баллы (BR-09, BR-10)
            Workers->>+Loyalty: POST начисление баллов 1:1<br/>с gateway_idempotency_key (500 мс, до 3 ретраев)
            Loyalty-->>-Workers: 200 OK
            Workers->>+DB: TX UPDATE payout BONUS -> SUCCESS
            DB-->>-Workers: COMMIT
        end

        Note over DB,Pay: Далее завершение по Сценарию 1 (блок 4: вебхук / 100% баллы)<br/>или по Сценарию 4 (опрос каждые 15 мин)
    else Оператор отклонил заявку с причиной (T-16, BR-24)
        API->>+DB: TX UPDATE claims=REJECTED (причина, resolved_at),<br/>history T-16, INSERT outbox_events (notifications.user.push.v1)
        DB-->>-API: COMMIT
        API-->>CRM: 200 OK
        Note over DB,Notif: REF -> Сценарий 0: доставка notifications.user.push.v1
        Notif-)Client: Push об отказе с причиной (AC-05.4)
    end
```

---

## 3. Сценарий 3: Дубль вебхука и нарушение порядка (out-of-order)

Платёжный шлюз доставляет события с гарантией at-least-once и может прислать повтор с тем же `event_id` (`EC-19`), прислать вебхук до сохранения `external_gateway_id` из ответа `202 Accepted`, доставить запоздалый `FAILED` после уже закрытого `COMPLETED` или прислать поздний результат по заявке в `MANUAL_REVIEW` после `T-12` (`T-17`).

```mermaid
sequenceDiagram
    autonumber
    participant Pay as Payment Service
    box Compensation Service
        participant API as Compensation API
        participant DB as PostgreSQL (claims_db)
    end

    Pay->>+API: POST /webhooks/v1/payments/refund-result<br/>(event_id, external_gateway_id, status, X-Signature, X-Timestamp)
    API->>API: Проверка подписи HMAC-SHA256<br/>и окна X-Timestamp (EC-20)

    break Неверная подпись или просроченный X-Timestamp (EC-20)
        API->>+DB: INSERT попытки в журнал аудита (EC-20)
        DB-->>-API: COMMIT
        API-->>Pay: 401 / 403 (статус заявки не меняется)
    end

    API->>+DB: TX SELECT payout_transactions, claims<br/>FOR UPDATE по external_gateway_id / event_id
    DB-->>-API: Строка транзакции и Claim (или не найдено)

    alt Кейс 1: Повторный вебхук с тем же event_id (EC-19, BR-22)
        API->>+DB: ROLLBACK / завершение без изменений
        DB-->>-API: OK
        API-->>Pay: 200 OK (без смены статуса и без outbox_events)
    else Кейс 2: Out-of-order — запоздалый FAILED после COMPLETED или REJECTED
        API->>+DB: INSERT предупреждения в журнал аудита<br/>(откат запрещён по BR-22) + COMMIT
        DB-->>-API: OK
        API-->>Pay: 200 OK (терминальный статус не меняется)
    else Кейс 3: Out-of-order — вебхук пришёл до сохранения external_gateway_id
        API->>+DB: ROLLBACK (строка с external_gateway_id не найдена)
        DB-->>-API: OK
        API-->>Pay: 503 Service Unavailable (Retry-After)
    else Кейс 4: Поздний SUCCESS в MANUAL_REVIEW после T-12 (переход T-17)
        API->>+DB: TX UPDATE payout CARD -> SUCCESS.<br/>Если все выплаты == SUCCESS: claims -> COMPLETED,<br/>history T-17, INSERT outbox_events (notifications.user.push.v1)
        DB-->>-API: COMMIT
        API-->>Pay: 200 OK
        Note over API,DB: REF -> Сценарий 0: доставка push в Notification Service.<br/>При клике L2 в CRM сервис вернёт 409 Conflict (AC-06.4)
    else Кейс 5: Поздний FAILED в MANUAL_REVIEW после T-12
        API->>+DB: TX UPDATE payout_transactions -> FAILED<br/>(Claim остаётся в MANUAL_REVIEW для решения L2)
        DB-->>-API: COMMIT
        API-->>Pay: 200 OK
    end
    deactivate API
```

---

## 4. Сценарий 4: Вебхук не пришёл за 15 минут (Polling & Escalation)

Если заявка находится в `PAYOUT_IN_PROGRESS` дольше `15 минут` без входящего вебхука, воркер периодически опрашивает `Payment Service` (`BR-21`, `A-12`). При ответах `PENDING` / `UNKNOWN` он увеличивает `poll_count` (`T-09`) и планирует следующую сверку через `15 минут` до достижения `max_poll_attempts` (`Q-22`, после чего `T-12`). При `FAILED` запускается повтор выплаты (`T-13`, до `4` попыток всего по `BR-20`). Вторая активная выплата заблокирована на уровне БД индексом `uq_payout_active_per_claim_type` ([ADR-004](adr/ADR-004-idempotency-and-double-refund-protection.md)).

```mermaid
sequenceDiagram
    autonumber
    box Compensation Service
        participant Workers as Background Workers (Polling / Retry)
        participant DB as PostgreSQL (claims_db)
    end
    participant Pay as Payment Service

    Note over Workers,Pay: Предусловие: Claim в PAYOUT_IN_PROGRESS, payout_transactions=PENDING (attempt_count=1)

    loop Каждые 15 мин, пока payout=PENDING и poll_count < max_poll_attempts (BR-21, Q-22)
        Workers->>+DB: Выборка payout_transactions<br/>WHERE status=PENDING AND next_poll_at <= NOW()
        DB-->>-Workers: Список выплат на сверку (attempt_count, poll_count)

        Workers->>Pay: GET /v1/refunds/{external_gateway_id}<br/>(timeout 1 000 мс, до 3 сетевых ретраев)

        break Ответ SUCCESS — подтверждение выплаты (T-10)
            Pay-->>Workers: 200 OK (status=SUCCESS)
            Workers->>+DB: TX UPDATE payout CARD -> SUCCESS.<br/>Если все выплаты == SUCCESS: claims -> COMPLETED,<br/>history T-10, INSERT outbox_events (notifications.user.push.v1)
            DB-->>-Workers: COMMIT
            Note over Workers,DB: REF -> Сценарий 0: push клиенту о выплате (AC-05.1)
        end

        break Ответ FAILED — отказ банка (T-11, BR-20)
            Pay-->>Workers: 200 OK (status=FAILED)
            Workers->>+DB: TX UPDATE payout -> FAILED,<br/>claims -> PAYOUT_FAILED, history T-11
            DB-->>-Workers: COMMIT

            alt Выполнено менее 4 попыток: attempt_count < 4 (T-13)
                Workers->>+DB: TX INSERT payout PENDING (attempt_count + 1),<br/>claims -> PAYOUT_IN_PROGRESS, history T-13
                DB-->>-Workers: COMMIT (uq_payout_active_per_claim_type открыт)
                Workers->>+Pay: POST /v1/refunds с gateway_idempotency_key<br/>(1 000 мс, до 3 сетевых ретраев)
                Pay-->>-Workers: 202 Accepted (external_gateway_id)
                Workers->>+DB: TX UPDATE external_gateway_id,<br/>next_poll_at = NOW() + 15 мин
                DB-->>-Workers: COMMIT
                Note over Workers,Pay: По BR-20 и контракту шлюза ключ допустим после FAILED.<br/>При строгом кэшировании FAILED ключ заменяется на attempt_{N+1} (ADR-004)
            else Все 4 попытки отклонены: attempt_count == 4 (T-14)
                Workers->>+DB: TX claims -> MANUAL_REVIEW (ALL_PAYOUT_ATTEMPTS_FAILED),<br/>history T-14, INSERT outbox_events (priority HIGH)
                DB-->>-Workers: COMMIT
                Note over Workers,DB: REF -> Сценарий 0: тикет в Support CRM L2 (AC-04.2)
            end
        end

        Pay-->>Workers: 200 OK (status=PENDING или UNKNOWN)

        break Достигнут лимит сверок: poll_count + 1 >= max_poll_attempts (T-12)
            Workers->>+DB: TX poll_count + 1, claims -> MANUAL_REVIEW<br/>(PAYOUT_POLL_LIMIT_EXCEEDED), history T-12, INSERT outbox_events
            DB-->>-Workers: COMMIT (payout остаётся в PENDING)
            Note over Workers,DB: Вторая выплата запрещена (BR-22).<br/>REF -> Сценарий 0: тикет L2 (AC-04.5), ждём L2 или T-17
        end

        Workers->>+DB: TX UPDATE poll_count = poll_count + 1,<br/>next_poll_at = NOW() + 15 мин (T-09)
        DB-->>-Workers: COMMIT (статус Claim не меняется)
    end
```

---

## Матрица покрытия интеграций (`03-architecture-c4.md` → Sequence)

| Интеграция из таблицы `03-architecture-c4.md` | Версия | Где отражена на диаграммах |
|---|---|---|
| `Mobile App / API Gateway` (`POST`/`GET /api/v1/claims`) | v1 (MVP) | Сценарий 1 (приём `202 Accepted` и `par` опрос `GET`) |
| `Order Service` (входная проверка `150 мс`, `1` ретрай `30 мс`) | v1 (MVP) | Сценарий 1 (краткий запрос `status`, `delivered_at`) |
| `Order Service` (фоновая проверка `VALIDATION`, `500 мс`, до `3` ретраев) | v1 (MVP) | Сценарий 1, Сценарий 2 (полный состав, скидки, оплаты) |
| `Antifraud Service` (`POST /internal/v1/scoring`, `2 000 мс`, `0` ретраев, CB) | v1 (MVP) | Сценарий 1, Сценарий 2 (`OPEN` CB, таймаут/`5xx`, `Trust Score < 60`) |
| `Payment Service` (`POST /v1/refunds`, `GET /v1/refunds/{id}`, `15 мин`, до `4` попыток) | v1 (MVP) | Сценарий 1, Сценарий 2, Сценарий 4 |
| `Payment Service` (вебхук результата, `HMAC-SHA256`) | v1 (MVP) | Сценарий 1, Сценарий 3 (дубль, out-of-order, `T-17`, поздний `FAILED`) |
| `Loyalty Service` (`1:1`, `500 мс`) | v1 (MVP) | Сценарий 1 (`opt` при сплите и 100% баллах), Сценарий 2 (`opt` при одобрении L2) |
| `Outbox Relay → Apache Kafka` (`Polling 500 мс`, `SKIP LOCKED`, `acks=all`) | v1 (MVP) | Сценарий 0 (базовый паттерн + ACK + `.dlq`), Сценарий 1, ссылки в Сценариях 2–4 |
| `Support CRM (L2)` (эскалация `support.escalation.created.v1`) | v1 (MVP) | Сценарий 0, Сценарий 2, Сценарий 4 |
| `Support CRM (L2)` (решение оператора `POST /internal/v1/claims/{id}/decision`) | v1 (MVP) | Сценарий 2 (`409`, `422`, `T-15`, `T-16`) |
| `Notification Service` (`notifications.user.push.v1`) | v1 (MVP) | Сценарий 0, Сценарий 1, Сценарий 2, ссылки в Сценариях 3–4 |
| `Logistics Service` (`logistics.delivery.delayed.v1`) | v2 (`Should`, `FL-02`) | Вне `v1 (MVP)`: поток не создаёт `Claim` (`BR-29`) и не вызывает антифрод (`BR-27`), показан на C4 L1/L2 |
| `Promo Service` (промокод `10%` до `1 000 ₽`) | v2 (`Should`, `FL-02`) | Вне `v1 (MVP)`: вызывается воркером из `FL-02`, показан на C4 L1/L2 |
| `Object Storage (S3 / MinIO)` (Presigned URL) | v2 (`Could`, `QUALITY_ISSUE`) | Вне `v1 (MVP)`: фото не требуется для `MISSING_ITEM` и `ORDER_NOT_RECEIVED` (`BR-04`), показан на C4 L1/L2 |