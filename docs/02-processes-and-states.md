# Процессы и состояния

Основа: [Бизнес-требования](01-business-requirements.md), [Допущения и вопросы](00-brief-and-assumptions.md), [Пограничные ситуации](edge-cases.md), [Use Cases](use-cases.md), [Функциональные требования](functional-requirements.md).

## 1. Целевой процесс TO-BE

Схема процесса автоматической компенсации и ручного разбора в L2: [to-be-compensation.bpmn](../diagrams/to-be-compensation.bpmn).

![TO-BE](../diagrams/to-be-compensation.svg)

## 2. State Machine сущности Claim

### 2.1. Границы модели

Модель состояний описывает жизненный цикл заявки на компенсацию по заказу в статусе `DELIVERED` (потоки FL-01 и FL-03).

Сценарии, которые не запускают State Machine:

- **Первичные проверки при подаче заявки (DR-01 - DR-04).** Если пользователь не входит в пилот (BR-19), заказ не в статусе `DELIVERED` (BR-01), по заказу уже существует заявка (BR-03) или с момента доставки прошло более 86 400 секунд (BR-02), новая заявка не создаётся. При повторном запросе с тем же `Idempotency-Key` возвращается уже созданная заявка (EC-11).
- **Промокод за опоздание доставки (FL-02).** Выдача промокода не создаёт заявку на компенсацию (BR-29, AC-10.1).
- **Отмена заявки пользователем.** Не входит в первую версию (A-08), статус `CANCELLED` не используется.

### 2.2. Статусы заявки

| Статус | Тип | Описание |
|---|---|---|
| `CREATED` | Начальный | Заявка прошла входные проверки и сохранена в таблице `claims` |
| `VALIDATION` | Промежуточный | Сверка состава заказа в Order Service, расчёт суммы возврата и проверка условий автообработки |
| `SCORING` | Промежуточный | Запрос Trust Score в Antifraud Service с таймаутом 2000 мс |
| `AUTO_APPROVED` | Промежуточный | Автоматическое одобрение (сумма до 1500,00 ₽ включительно, Trust Score от 60, бюджет зарезервирован) |
| `MANUAL_REVIEW` | Ожидание L2 | Заявка передана оператору L2 в Support CRM с причиной эскалации |
| `PAYOUT_IN_PROGRESS` | Ожидание шлюза | Запрос на выплату отправлен в Payment Service или Loyalty Service, ожидание вебхука или опрос по таймеру 15 минут |
| `PAYOUT_FAILED` | Ошибка выплаты | Платёжный шлюз отклонил попытку возврата (`FAILED`) |
| `COMPLETED` | Конечный | Выплата подтверждена (`SUCCESS`), пользователю отправлено уведомление |
| `REJECTED` | Конечный | В компенсации отказано при проверке позиций заказа или оператором L2 |

### 2.3. Диаграмма состояний

```mermaid
stateDiagram-v2
    [*] --> CREATED : POST /api/v1/claims (проверки DR-01 - DR-04 пройдены)

    CREATED --> VALIDATION : Запуск сверки заказа и расчёта суммы

    VALIDATION --> SCORING : Автообработка доступна и бюджет зарезервирован
    VALIDATION --> MANUAL_REVIEW : Автообработка недоступна (gw_auto = Нет)
    VALIDATION --> REJECTED : Позиций нет в чеке или сумма равна 0

    SCORING --> AUTO_APPROVED : Trust Score >= 60
    SCORING --> MANUAL_REVIEW : Trust Score < 60 или ошибка/таймаут 2000 мс

    AUTO_APPROVED --> PAYOUT_IN_PROGRESS : Отправлен запрос на выплату

    PAYOUT_IN_PROGRESS --> PAYOUT_IN_PROGRESS : Таймер 15 мин (PENDING / UNKNOWN, лимит не исчерпан)
    PAYOUT_IN_PROGRESS --> COMPLETED : Вебхук или опрос SUCCESS
    PAYOUT_IN_PROGRESS --> PAYOUT_FAILED : Вебхук или опрос FAILED
    PAYOUT_IN_PROGRESS --> MANUAL_REVIEW : Лимит сверок исчерпан (PENDING / UNKNOWN)

    PAYOUT_FAILED --> PAYOUT_IN_PROGRESS : Повтор выплаты (попыток < 4)
    PAYOUT_FAILED --> MANUAL_REVIEW : Все 4 попытки отклонены

    MANUAL_REVIEW --> PAYOUT_IN_PROGRESS : Одобрение L2 (нет выплаты в PENDING или SUCCESS)
    MANUAL_REVIEW --> REJECTED : Отказ L2 с указанием причины
    MANUAL_REVIEW --> COMPLETED : Поздний вебхук SUCCESS

    COMPLETED --> [*]
    REJECTED --> [*]
```

### 2.4. Таблица переходов

При каждом изменении статуса в одной транзакции БД обновляется таблица `claims` и добавляется запись в `claim_status_history`. При переходе T-09 статус заявки не меняется, поэтому новая строка в `claim_status_history` не добавляется, а обновляется только счётчик сверок. Записи в `outbox_events` создаются в той же транзакции для событий, требующих отправки в Kafka.

| № | Из статуса | В статус | Триггер | Условие | Побочный эффект (`claim_status_history`, `outbox_events`, БД) | Инициатор |
|---|---|---|---|---|---|---|
| T-01 | Нет (создание) | `CREATED` | Запрос `POST /api/v1/claims` | Пройдены проверки DR-01 - DR-04, `Idempotency-Key` новый | Создание записи в `claims`, запись в `claim_status_history` (`from_status = NULL`, `to_status = CREATED`), `outbox_events`: нет | Пользователь (API) |
| T-02 | `CREATED` | `VALIDATION` | Начало обработки заявки | Запись в `claims` сохранена | Обновление `claims`, запись в `claim_status_history`, запрос заказа в Order Service (FR-05), `outbox_events`: нет | Compensation Service |
| T-03 | `VALIDATION` | `REJECTED` | Завершена сверка состава заказа | Позиции отсутствуют в заказе, неверное количество или сумма возврата равна 0 | Обновление `claims` (`REJECTED`, `resolved_at`), запись в `claim_status_history`, `outbox_events`: `notifications.user.push.v1` (ключ `user_id`) | Compensation Service |
| T-04 | `VALIDATION` | `MANUAL_REVIEW` | Проверка условий автообработки | Выключатель отключён (BR-17), нехватка месячного лимита (BR-16), сумма больше 1500,00 ₽ (BR-11) или тип `ORDER_NOT_RECEIVED` (BR-32) | Обновление `claims` (`MANUAL_REVIEW`, причина эскалации), запись в `claim_status_history`, `outbox_events`: `support.escalation.created.v1` (ключ `order_id`) | Compensation Service |
| T-05 | `VALIDATION` | `SCORING` | Проверка условий автообработки | Тип `MISSING_ITEM`, автоматика включена, сумма до 1500,00 ₽, бюджет зарезервирован (BR-15, BR-16) | Обновление `claims`, запись в `claim_status_history`, запрос в Antifraud Service (таймаут 2000 мс), `outbox_events`: нет | Compensation Service |
| T-06 | `SCORING` | `AUTO_APPROVED` | Ответ Antifraud Service | `trust_score >= 60` (BR-12) | Обновление `claims` (`AUTO_APPROVED`, `trust_score`, сумма возврата), запись в `claim_status_history`, `outbox_events`: нет | Compensation Service |
| T-07 | `SCORING` | `MANUAL_REVIEW` | Ответ или сбой Antifraud Service | `trust_score < 60` (BR-12), таймаут больше 2000 мс или ошибка сервиса (BR-13) | Обновление `claims` (`MANUAL_REVIEW`, `trust_score` при наличии, причина эскалации), запись в `claim_status_history`, `outbox_events`: `support.escalation.created.v1` (ключ `order_id`) | Compensation Service |
| T-08 | `AUTO_APPROVED` | `PAYOUT_IN_PROGRESS` | Отправка запроса на возврат | Сумма и способ возврата рассчитаны (BR-09, BR-10), других выплат по заявке нет (BR-22) | Создание записи в `payout_transactions` (`PENDING`, `attempt_count = 1`), обновление `claims`, запись в `claim_status_history`, запуск таймера 15 минут, `outbox_events`: нет | Compensation Service |
| T-09 | `PAYOUT_IN_PROGRESS` | `PAYOUT_IN_PROGRESS` | Таймер 15 минут и опрос шлюза | Вебхук не получен или шлюз вернул `PENDING` / `UNKNOWN`, при этом `poll_count < max_poll_attempts` (BR-21, Q-22) | `claims` и `claim_status_history` не меняются, `poll_count + 1`, запуск следующего таймера 15 минут, `outbox_events`: нет | Воркер сверки |
| T-10 | `PAYOUT_IN_PROGRESS` | `COMPLETED` | Вебхук или ответ при опросе | Итоговый статус платежа `SUCCESS` (BR-21, AC-04.4) | Обновление `payout_transactions` (`SUCCESS`), обновление `claims` (`COMPLETED`, `resolved_at`), запись в `claim_status_history`, `outbox_events`: `notifications.user.push.v1` (ключ `user_id`, AC-05.1) | Webhook Handler / Воркер сверки |
| T-11 | `PAYOUT_IN_PROGRESS` | `PAYOUT_FAILED` | Вебхук или ответ при опросе | Банк отклонил попытку выплаты (`FAILED`, BR-20) | Обновление `payout_transactions` (`FAILED`), обновление `claims` (`PAYOUT_FAILED`), запись в `claim_status_history`, `outbox_events`: нет | Webhook Handler / Воркер сверки |
| T-12 | `PAYOUT_IN_PROGRESS` | `MANUAL_REVIEW` | Таймер 15 минут и опрос шлюза | Статус `PENDING` / `UNKNOWN` и лимит сверок исчерпан (`poll_count >= max_poll_attempts`, BR-21, Q-22) | Обновление `claims` (`MANUAL_REVIEW`, причина эскалации), `payout_transactions` остаётся в `PENDING`, запись в `claim_status_history`, `outbox_events`: `support.escalation.created.v1` (ключ `order_id`) | Воркер сверки |
| T-13 | `PAYOUT_FAILED` | `PAYOUT_IN_PROGRESS` | Повторная отправка выплаты | Выполнено менее 4 попыток (`attempt_count < 4`, BR-20) | Создание/обновление попытки в `payout_transactions` (`PENDING`, `attempt_count + 1`) с тем же ключом идемпотентности, обновление `claims`, запись в `claim_status_history`, запуск таймера 15 минут, `outbox_events`: нет | Воркер повторов |
| T-14 | `PAYOUT_FAILED` | `MANUAL_REVIEW` | Исчерпан лимит повторов | Выполнено 4 неудачные попытки (`attempt_count == 4`, BR-20, AC-04.2) | Обновление `claims` (`MANUAL_REVIEW`, причина эскалации), запись в `claim_status_history`, `outbox_events`: `support.escalation.created.v1` (ключ `order_id`) | Воркер повторов |
| T-15 | `MANUAL_REVIEW` | `PAYOUT_IN_PROGRESS` | Одобрение оператора L2 | По заявке нет транзакции в `PENDING` или `SUCCESS` (BR-22, AC-06.4) | Создание записи в `payout_transactions` (`PENDING`, `attempt_count = 1`), обновление `claims`, запись в `claim_status_history` (инициатор оператор), запуск таймера 15 минут, `outbox_events`: нет | Оператор L2 |
| T-16 | `MANUAL_REVIEW` | `REJECTED` | Отказ оператора L2 | Указана причина отказа (BR-24, AC-06.3), нет выплаты в `SUCCESS` | Обновление `claims` (`REJECTED`, причина отказа, `resolved_at`), запись в `claim_status_history` (инициатор оператор), `outbox_events`: `notifications.user.push.v1` (ключ `user_id`, AC-05.4) | Оператор L2 |
| T-17 | `MANUAL_REVIEW` | `COMPLETED` | Поздний вебхук после эскалации T-12 | По заявке есть транзакция в `PENDING`, получен статус `SUCCESS` | Обновление `payout_transactions` (`SUCCESS`), обновление `claims` (`COMPLETED`, `resolved_at`), запись в `claim_status_history`, `outbox_events`: `notifications.user.push.v1` (ключ `user_id`, AC-05.1) | Webhook Handler |

При поступлении позднего вебхука `FAILED` для заявки в `MANUAL_REVIEW` статус заявки не меняется, а транзакция в `payout_transactions` обновляется на `FAILED`. После этого оператор L2 может одобрить повторную выплату (T-15) или отказать в компенсации (T-16).

### 2.5. Запрещённые переходы

| Запрещённый переход | Основание |
|---|---|
| `COMPLETED` -> любой статус | Конечный статус, повторная выплата и переоткрытие запрещены (BR-22, AC-04.4) |
| `REJECTED` -> любой статус | Конечный статус, повторное рассмотрение по заказу не выполняется (BR-03, UC-03) |
| Любой статус -> `CANCELLED` | Отмена заявки пользователем не входит в первую версию (A-08) |
| `CREATED` -> `AUTO_APPROVED`, `CREATED` -> `PAYOUT_IN_PROGRESS` | Нельзя пропускать сверку состава заказа и расчёт суммы в `VALIDATION` (FR-05, FR-06) |
| `VALIDATION` -> `AUTO_APPROVED`, `VALIDATION` -> `PAYOUT_IN_PROGRESS` | Автоматическое одобрение без оценки в Antifraud Service запрещено (US-07, BR-12, BR-15) |
| `SCORING` -> `REJECTED` | При низком Trust Score или сбое антифрода заявка передаётся в `MANUAL_REVIEW` (BR-12, BR-13) |
| `SCORING` -> `COMPLETED`, `AUTO_APPROVED` -> `COMPLETED` | Закрытие с выплатой возможно только после подтверждения в `PAYOUT_IN_PROGRESS` |
| `MANUAL_REVIEW` -> `AUTO_APPROVED` | Ручное решение оператора не может учитываться как автоматическое в метрике Auto-resolution rate (A-24, AC-09.3) |
| `MANUAL_REVIEW` -> `PAYOUT_IN_PROGRESS` при активной выплате | Запрещено при наличии транзакции в `PENDING` или `SUCCESS` (BR-22, AC-04.5, AC-06.4) |
| `PAYOUT_FAILED` -> `COMPLETED` | Успешное закрытие невозможно без повторной попытки через `PAYOUT_IN_PROGRESS` |
| `PAYOUT_IN_PROGRESS` -> `REJECTED` | Отказ возможен только после ручного разбора в `MANUAL_REVIEW` (BR-24) |

### 2.6. Проверка модели и сверка с BPMN

- **Конечные статусы:** `COMPLETED` и `REJECTED`. Из каждого из остальных 7 статусов есть выход по событию обработки, решению оператора или таймеру (2000 мс в `SCORING`, 15 минут с ограничением по Q-22 в `PAYOUT_IN_PROGRESS`, до 4 попыток в `PAYOUT_FAILED`).
- **Соответствие [to-be-compensation.bpmn](../diagrams/to-be-compensation.bpmn):**
  - `gw_valid` («Нет» -> «Заявка не создана») соответствует проверкам DR-01 - DR-04 до создания `CREATED`.
  - `gw_auto` («Нет») соответствует прямому переходу `VALIDATION` -> `MANUAL_REVIEW` в обход `SCORING`.
  - `task_scoring`, граничная ошибка 2000 мс и `gw_score` соответствуют статусу `SCORING` и переходам T-06, T-07.
  - `gw_event_based` (вебхук или таймер 15 минут), `gw_pay_ok` и `gw_poll_limit` соответствуют `PAYOUT_IN_PROGRESS` и переходам T-09 - T-12.
  - `gw_retries` («Попыток < 4?») соответствует `PAYOUT_FAILED` и переходам T-13, T-14.
  - `ev_l2_reply` и `gw_l2_ok` соответствуют `MANUAL_REVIEW` и переходам T-15, T-16.
  - Переход T-17 (поздний вебхук `SUCCESS` в `MANUAL_REVIEW`) дополняет схему BPMN для закрытия заявки без повторной выплаты по BR-22.

Основание: BR-01 - BR-03, BR-11 - BR-24, BR-29, BR-32, A-08, A-24, Q-22, DR-01 - DR-11, EC-11, EC-17 - EC-19.

Связанные материалы: [Бизнес-требования](01-business-requirements.md), [Use Cases](use-cases.md), [Функциональные требования](functional-requirements.md), [Пограничные ситуации](edge-cases.md).
