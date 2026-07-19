# Контракты событий

Каждый бизнес-событие использует единый envelope: `event_id`, `event_type`,
`correlation_id`, `occurred_at`, `version` и `data`. Контракты намеренно
запрещают неизвестные поля, чтобы несовместимые изменения не проходили молча.

| Событие | Топик | Версия | Назначение |
| --- | --- | --- | --- |
| `OrderCreated` | `orders.created` | 1 | Заказ принят API |
| `PaymentAuthorized` | `payments.authorized` | 1 | Платёж авторизован |
| `PaymentRejected` | `payments.rejected` | 1 | Платёж отклонён |

`orders.dlq` содержит envelope `IncomingEventRejected`; его поле
`data.original_event` сохраняет исходное сообщение для диагностики. Такой
служебный envelope не является частью внешнего доменного контракта.

