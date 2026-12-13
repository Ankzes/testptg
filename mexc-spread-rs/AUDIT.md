# MEXC Spread Bot v0.3 — 10 последовательных аудитов

Основа: архив v0.2. Анализ проводился одним ассистентом, не группой автономных агентов. Исходный архив не изменялся. Дата: 12.12.2026. Статический анализ и независимые расчётные тесты не заменяют компиляцию или тестирование программы на VPS. Критерий допуска: только Paper/Replay после успешной сборки. Live не допущен.

| № | Направление | Найденное / изменение | Остаточный риск / тест |
|---|---|---|---|
| 1 | Rust Core | Новые модули l2/private/queue/replay/scanner; совместимые defaults Config; раздельные wall-clock и event-time функции; обновление версии Cargo. | Rust compiler отсутствует, Cargo.lock не создан. Типы и зависимости проверены чтением, не компилятором. |
| 2 | MEXC API | Сверка Protobuf tags 304/313/314/315, listenKey POST/PUT/DELETE, @50ms. Клоны API делят cooldown 418/429; старые варианты cumulativeQuoteQty сохранены. | Не проверены реальные ответы аккаунта и актуальные лимиты конкретного ключа; cooldown не глобален между процессами. |
| 3 | WebSocket/L2 | Снимок 5000, первый перекрывающий пакет, последовательность после bridge, удаление нулей, проверка пустого/crossed book, ограничение 20000 уровней на сторону, generation, переподключение. Snapshot REST с timeout; чтение WS во время снимка приостанавливается, пакеты остаются в сетевом буфере, continuity проверяется. | Нет гарантии полного стакана за границей снимка; нет сетевого live-test, gap mock на уровне структуры. |
| 4 | Order execution | Private WS через listenKey, обновление 25 мин, подсказка по активному client ID, REST остаётся authoritative, попытка отмены при обрыве. HTTP mock: partial/final, regression, 429/500, lost acknowledgement, cancel. | Mock-тесты Rust написаны, не исполнены. Возможна ручная сверка при неопределённом состоянии, нет автозакрытия без данных. |
| 5 | Risk | Сохранены 50/10/2.50/10, один активный ордер, reserve, Decimal, durable marker, day stop, fee-inclusive sizing; запрет входа после сбоя приватного канала. | $3 не гарантирован, остановка не равна ликвидации; при rate limit отмена может быть заблокирована. |
| 6 | Strategy | Сигналы 2s momentum, nominal top-5 imbalance, фильтр tick alignment. Пороги конфигурируемы; очередь видимого объёма с 2× резервом, сделки учитываются по объёму. | Эвристики не валидированы на рынке. Queue не знает hidden liquidity и реальный FIFO, отмены игнорируются. |
| 7 | Performance | BTreeMap O(log n) на обновление, top-5 без полного сортирования, bounded history, прямой Decimal parsing, bounded queues, запись через blocking writer, фильтрация приватных пробуждений, до 3 конкурентных L2-проверок. | Сложность расчётная; CPU, RAM, p95/p99 и throughput не замерялись. Полная L2 дороже старого BBO. |
| 8 | Fault tolerance | Лимиты на сообщения/уровни/запись, пропуск старых версий, stop on gaps, incomplete capture reject, scanner backoff, private fail-closed, mock scenarios. | Нет автоматического восстановления реального инвентаря, устаревший стакан блокирует действия. Ключ при выходе runtime может истечь по TTL, а не удалиться. |
| 9 | Paper/Replay | Общие entry/exit/queue/risk формулы, event-time, время получения, fees, mark-to-market, drawdown, incomplete capture checks; unit fixtures и независимые Python-проверки. | Replay не точная копия live engine: не учитывает асинхронность REST, реальные задержки отмен, полное L2 или обмен реальными ордерами. |
| 10 | Regression/deploy | Python regression, JSON/TOML, shell syntax, ZIP CRC, инструкция и CI; Rust mock URLs доступны только в test module. Live выключен по умолчанию. | Нет Rust test/clippy/build/cargo audit, реальные бэктест и нагрузка не выполнены. |

## Фактическая верификация

См. `TEST_RESULTS.txt`. 42 Python unit tests, включая старые 24, 18 новых; 20 000 старых случайных сценариев и 15 000 новых (5 000 L2 sequences, 10 000 queue sequences, по 5 событий в каждой последней). Независимые модели проверяют формулы и инварианты, но не исполняют Rust. В Rust 38 тестовых функций (37 по умолчанию, ещё 1 при feature live-trading), включая fixtures Protobuf, mock REST и replay. Компилятор не установлен. Не утверждаем успешную компиляцию или отсутствие ошибок.

## Критические блокеры до реальных денег

1. Скомпилировать обе конфигурации, запустить все тесты, Clippy, проверить advisories и зафиксировать Cargo.lock.
2. Подтвердить реальные L2 и private wire/ack в безопасном окружении, проверить REST rules/min-notional, fees и TTL; private поток пока проверяется только статически.
3. Записать реальный рынок нескольких пар и дней; проверить независимые данные и устойчивость PnL после комиссий, задержек, проскальзывания и стоимости VPS. Сверить offline replay с Paper. Не считать 20% в сутки ожидаемым результатом.
4. Добавить end-to-end harness всего торгового цикла с подменой WS и REST, включая crash/restart и частичное исполнение на фоне разрыва. Текущий mock покрывает API-слой, не весь процесс.
5. Измерить p50/p95/p99 REST и WS задержек, rate limits, CPU/RAM и скорость реконструкции стакана. Не увеличивать агрессивность до измерений.
6. Операционный план ручной сверки остатков и незакрытых заявок. При любом расхождении Live прекращается. Не включать auto-restart Live.

## Документация MEXC (сверена в ходе аудита)
- https://www.mexc.io/api-docs/spot-v3/websocket-market-streams/how-to-properly-maintain-a-local-copy-of-the-order-book
- https://www.mexc.co/api-docs/spot-v3/websocket-user-data-streams/listen-key
- https://www.mexc.co/api-docs/spot-v3/websocket-user-data-streams/spot-account-orders
- https://github.com/mexcdevelop/websocket-proto/blob/main/PushDataV3ApiWrapper.proto
- https://github.com/mexcdevelop/websocket-proto/blob/main/PublicAggreDepthsV3Api.proto
- https://github.com/mexcdevelop/websocket-proto/blob/main/PrivateOrdersV3Api.proto
- https://www.mexc.io/api-docs/spot-v3/change-log
