# Диаграммы

## AS-IS: ручная компенсация
Обращение пользователя, проверка заказа, проверка на фрод, начисление.
Источник: [as-is-compensation.bpmn](as-is-compensation.bpmn)

![AS-IS](as-is-compensation.svg)

## TO-BE: автоматическая компенсация
Проверка заявки, антифрод-скоринг, возврат через платёжный шлюз и ручной разбор в L2. Если вебхук не поступил или шлюз вернул PENDING / UNKNOWN, сервис повторно проверяет статус каждые 15 минут. После исчерпания лимита сверок заявка передаётся в L2.
Источник: [to-be-compensation.bpmn](to-be-compensation.bpmn)

![TO-BE](to-be-compensation.svg)

## C4 Level 1: System Context
Контекст системы, акторы (`Пользователь`, `Оператор поддержки L2`), смежные сервисы первой версии (`v1 / MVP`) и контур второй очереди (`v2`: `FL-02` и `QUALITY_ISSUE`).
Источник: [c4-context.drawio](c4-context.drawio)

![C4 Level 1](c4-context.svg)

## C4 Level 2: Containers
Контейнеры внутри границы сервиса (`Compensation API`, `Background & Payout Workers`, `PostgreSQL`, `Outbox Relay`), топики `Apache Kafka` и внешние интеграции.
Источник: [c4-containers.drawio](c4-containers.drawio)

![C4 Level 2](c4-containers.svg)