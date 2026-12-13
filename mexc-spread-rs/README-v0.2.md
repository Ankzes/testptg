# Дополнение v0.2 — аудит перед VPS

**Статус: не скомпилировано, не проверено на реальной бирже.** Результаты 10 статических проходов и независимых тестов: [AUDIT.md](AUDIT.md). Реальная отправка/отмена ордеров отключена по умолчанию на уровне feature Cargo `live-trading` и дополнительно проверяется в API. Обычная сборка и Docker предназначены для paper/scan/latency/check. Не включайте live до успешного CI, проверки API, реального paper и независимой проверки исполнения. Старые инструкции live ниже оставлены для контекста; обычный `cargo build --release` больше не позволяет live. Аккаунтный `check` использует `/api/v3/order/test`, не matching engine.

Сначала выполните `bash scripts/verify.sh`. Включено 23 Rust unit-теста (в этой среде не запущены) и 24 независимых Python-теста (запущены успешно). Исходный v0.1 не изменён. При остановке из-за ошибки paper сохраняет `state/paper/unclean.json`; прерванный прогон не считается чистым. Архивируйте всё состояние paper только для нового независимого прогона; никогда не переносите такой сброс на live. В штатной ситуации paper сохраняет капитал между запусками; можно изучать накопленный результат. Для live не меняйте торговые средства и конфиг в течение дня.

# MEXC Spread Bot / Rust v0.1 — исследовательский прототип

**ВНИМАНИЕ: не проверен компилятором и не тестировался на бирже в среде создания.**
В комплекте исходники, а не готовый проверенный бинарник. Сначала соберите, выполните тесты и прогоните paper. Не используйте реальные ключи, пока не проверили код и соответствие API. Торговая стратегия не доказана историческими или live-результатами. Вы можете потерять весь торговый депозит. $10/день — цель остановки, не прогноз; $3 — желаемый максимум, не гарантируемый предел. Stop threshold установлен в $2.50, но рынок/сеть способны увеличить потери. Учитываются только торговые активы USDT и base, не расходы VPS, налоги и иные счета.

## Что реализовано

- MEXC Spot v3, один инструмент `*USDT`, без фьючерсов, плеча, шортов и выводов.
- Публичные WebSocket Protobuf `bookTicker` (BBO) и `deals`, 50 ms; reconnect, ping, защита от устаревших данных и повторных trades. Полный L2-стакан НЕ реализован: используются лучшие bid/ask и их объемы.
- Decimal вместо float для торговых величин. Шаг цены/количества, min order, типы ордеров из exchangeInfo; аккаунтные maker/taker fees в check/live.
- Один активный ордер; buy LIMIT_MAKER по bid, затем sell LIMIT_MAKER по ask или выше минимальной цены с учетом приобретения, комиссии и целевой маржи. При недостатке спреда, объема или сильном BBO imbalance новые сделки не начинаются. При стопе/таймауте позиции отменяется пассивная заявка, затем при свежих данных и достаточной ликвидности выполняется market sell. Это не гарантирует цену исполнения. Частичные исполнения обрабатываются через REST order status и балансы.
- Подписанные REST запросы HMAC-SHA256. Уникальный clientOrderId, записывается перед отправкой. Неоднозначные ошибки не вызывают повторный POST. Попытка отмены/проверки только собственного ордера. Любая неясность — stop и ручная проверка.
- Paper по реальным публичным сделкам с консервативной моделью: цена должна пройти за лимит, направление и объем сделки учитываются, задержка 250 ms, комиссия и условное market-slippage. Даже такой симулятор не воспроизводит точно очередь, исполнение, задержки биржи или реальные частичные сделки.
- Дневная база equity сохраняется по UTC; остановка при -2.50 / +10 USDT, резерв на ожидаемый риск следующей сделки, cooldown. Процесс останавливается на границе UTC дня; ручной запуск на следующий день. Никакого автоперезапуска live.
- `scan`: разовый отбор по объему 24h >= 100000 USDT, BBO depth, spread, оценочной комиссии, API-supported symbols; исключает некоторые распространенные leveraged tokens, но список не исчерпывающий. Не выбирает актив автоматически.
- `latency`: 15 запросов REST ping с повторным использованием соединения. `check`: авторизованные read-запросы и `/api/v3/order/test` без попадания в matching engine. Не является полноценным sandbox.
- Конфиги systemd и Docker (по умолчанию paper), unit tests, GitHub Actions.

## 1. Установка Ubuntu/Debian на VPS

На собственном VPS (с доступом к MEXC в рамках правил биржи и местного законодательства):

```bash
sudo apt update
sudo apt install -y build-essential pkg-config ca-certificates curl unzip chrony
sudo systemctl enable --now chrony
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
. "$HOME/.cargo/env"
rustc --version
```

С локального компьютера загрузите ZIP через scp (или SFTP):

```bash
scp mexc-spread-rs.zip USER@SERVER_IP:~/
```

На сервере:

```bash
unzip mexc-spread-rs.zip
cd mexc-spread-rs
cargo test --all-targets
cargo build --release
./target/release/mexc-spread latency
./target/release/mexc-spread scan
```

Если сборка, тесты, API или WS не работают — не запускать live. Cargo.lock не включен: зависимости не разрешались в среде создания; после успешной сборки сохраните Cargo.lock и используйте `cargo build --release --locked` для повторной сборки.

## 2. Выбор VPS и пары

Не считайте Токио, Сингапур или Гонконг гарантированно близкими к matching engine. Измерьте RTT с нескольких доступных регионов, например Tokyo, Singapore, Hong Kong, Seoul; выбирайте по устойчивому p50/p95 REST и времени обработки на конкретном аккаунте. CDN и REST gateway могут находиться отдельно от matching engine. `latency` не измеряет время обработки ордеров. Проверяйте chrony (`chronyc tracking`), отсутствие потерь и цену VPS. Достаточно начать с 1–2 vCPU/1–2 GB RAM, если только один инструмент и нет других тяжелых задач; сборка может потребовать больше RAM или swap.

`scan` — только срез рынка. Большой спред часто означает плохое исполнение. Возьмите несколько кандидатов, проверьте реальные комиссии, затем отдельно тестируйте их. `BTCUSDT` в config — безопасная для ознакомления пара-заглушка, вероятно с очень узким спредом: бот может вообще не торговать. Не занижайте фильтры ради количества сделок.

## 3. Paper mode (не требует API keys)

```bash
./target/release/mexc-spread paper config.json 2>&1 | tee paper.log
```

Не менее 7–14 суток с учетом ручного перезапуска на следующий UTC день; оцените число исполнений, средний net PnL, worst drawdown, длительность позиций, комиссии, частоту emergency sells и disconnects. Сравните с passive benchmark. Никакого реального ордера в paper. `state/paper/day.json` и `wallet.json` сохраняют дневную базу и виртуальный баланс. Для новой пары используйте отдельную копию проекта или архивируйте `state/paper` после остановки. Если paper прерван с открытой виртуальной позицией, он потребует сброса/архивации виртуального состояния (не относится к live).

Пример math: при размере заявки $10 и чистой марже 0.12% один удачный полный оборот дает $0.012, так что цель $10 потребовала бы 834 таких оборота без убыточных сделок. Это не реалистичный гарантированный режим для $50.

## 4. Config

Все десятичные значения — строки. Размер капитала и ордера ограничены кодом; максимальная стартовая equity $50, не более 50% капитала в новой покупке. Устойчивый режим может не совершать ни одной сделки.

| Поле | По умолчанию | Значение |
|---|---:|---|
| capital | 50 | Максимум стартовой equity (USDT) |
| order_usdt | 10 | Максимум новой покупки без комиссии |
| daily_target | 10 | Дневная цель остановки (не обещанная прибыль) |
| daily_stop | 2.50 | Мягкий порог дневного риска, может быть превышен |
| min_net_bps | 12 | Минимальная расчетная чистая маржа (0.12%) |
| max_spread_bps | 100 | Не покупать на спреде >1% |
| max_imbalance | 0.65 | Максимальный абсолютный дисбаланс BBO |
| min_depth_multiple | 3 | Минимум объема с обеих сторон BBO в единицах позиции |
| maker_fee_paper / taker_fee_paper | 0.001 / 0.001 | Условные 0.1%, изменить на проверенные ставки |
| slippage_bps_paper | 10 | Условное проскальзывание market exit, 0.1%; также резерв риска |
| position_stop_bps | 100 | Стоп по оценке ликвидационной стоимости (1%) |
| buy_ttl_ms | 6000 | Отмена зависшей покупки |
| max_hold_ms | 45000 | Максимальная плановая длительность позиции до принудительной попытки выхода |
| stale_ms | 2500 | Отказ от торговли по устаревшему BBO |
| poll_ms | 1100 | REST control loop, не HFT matching latency |
| paper_latency_ms | 250 | Модель задержки ордера |
| cooldown_ms | 3000 | Пауза между циклами |

## 5. Проверка API (реальный аккаунт, без исполнения)

Только отдельный spot субаккаунт/выделенный счет, без других активов кроме USDT и остатка base <=0.25 USDT. Не торгуйте вручную на нем одновременно, не переводите средства в течение торгового дня, отключите оплату комиссии сторонним токеном (например MX, если применимо). Ключ: чтение баланса, чтение ордеров, spot trade. **Никаких прав вывода/перевода**, ограничьте IP VPS и инструмент, если поддерживается. Не передавайте ключи в чат или GitHub.

```bash
read -rsp 'API key: ' MEXC_API_KEY; echo
read -rsp 'API secret: ' MEXC_API_SECRET; echo
export MEXC_API_KEY MEXC_API_SECRET
./target/release/mexc-spread check config.json
unset MEXC_API_KEY MEXC_API_SECRET
```

Проверьте возвращенные комиссии, правила пары и `/api/v3/order/test`. Если тест не прошел, не запускайте live; он не проверяет все сценарии реальных исполнений.

## 6. Live (реальные средства, только после независимой проверки)

Начните с минимального допустимого номинала, не с $50 на заявку. На счете только деньги, которые готовы потерять. Для запуска нужно явное подтверждение окружением:

```bash
read -rsp 'API key: ' MEXC_API_KEY; echo
read -rsp 'API secret: ' MEXC_API_SECRET; echo
export MEXC_API_KEY MEXC_API_SECRET
export MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS
./target/release/mexc-spread live config.json
unset MEXC_API_KEY MEXC_API_SECRET MEXC_LIVE_ACK
```

Ctrl+C / SIGTERM инициируют отмену и выход по свежим данным. При ошибке связи программа пытается отменить отслеживаемый ордер, но не гарантирует отмену и не продает по неизвестным данным. Проверяйте биржу вручную. `state/live/unclean.json` — durable marker: если процесс аварийно завершился, дальнейший live запрещен. Сверьте ID, историю исполнений, открытые ордера, баланс, отмените оставшееся и закройте/обработайте позицию сами. Только после этого архивируйте marker (не удаляйте `day.json` для обнуления риска); на следующем запуске бот дополнительно проверит остатки. Не меняйте символ при активном состоянии. Если equity после прибыли >50, перед новым торговым днем приведите отдельный аккаунт к заданному лимиту; не сбрасывайте дневную базу в течение дня.

## 7. systemd (по умолчанию paper)

После успешной сборки из папки проекта:

```bash
sudo useradd --system --home /opt/mexc-spread --shell /usr/sbin/nologin mexcbot
sudo mkdir -p /opt/mexc-spread/target/release /opt/mexc-spread/state
sudo install -m 755 target/release/mexc-spread /opt/mexc-spread/target/release/mexc-spread
sudo install -m 644 config.json /opt/mexc-spread/config.json
sudo chown -R mexcbot:mexcbot /opt/mexc-spread/state
sudo install -m 644 deploy/mexc-paper.service /etc/systemd/system/mexc-paper.service
sudo systemctl daemon-reload
sudo systemctl start mexc-paper
sudo journalctl -u mexc-paper -f
# stop: sudo systemctl stop mexc-paper
```

Live unit поставляется отдельно, никогда не включается на автозапуск. После независимой проверки:

```bash
sudo systemctl stop mexc-paper
sudo install -d -m 700 /etc/mexc-spread
sudo install -m 600 deploy/live.env.example /etc/mexc-spread/live.env
sudoedit /etc/mexc-spread/live.env
sudo install -m 644 deploy/mexc-live.service /etc/systemd/system/mexc-live.service
sudo systemctl daemon-reload
# Только после настройки, тестов и подтверждения риска:
# sudo systemctl start mexc-live
# sudo journalctl -u mexc-live -f
```

`Restart=no` — намеренно. Никогда не игнорируйте выход с ошибкой. Для аварийной остановки также откройте MEXC, отмените свои ордера и проверьте баланс. Нет биржевого dead-man switch.

Docker paper (опционально): `docker build -t mexc-spread .` затем `docker volume create mexc-paper-state`, `docker run --rm -v mexc-paper-state:/app/state mexc-spread`. Для live предпочтительнее systemd, чтобы проверять права и состояние.

## 8. Что еще требуется до production

Не запускались cargo tests, live API, независимая проверка конкурентности/отказоустойчивости и статистический backtest. Нет Cargo.lock. Публичный BBO не равен полноценному L2, нет точного queue position, нет приватного WS order/deals: статус активного ордера запрашивается ~1.1 s (без учёта сетевого времени), баланс в простое ~5.5 s, так что это спред-скальпер, а не HFT. Реальные комиссии могут измениться между проверками. Нет автоматического восстановления позиций после падения. Возможны API-ошибки по отдельным парам/аккаунтам, dust после частичного исполнения, ложные/пропущенные срабатывания при задержках, отклонение post-only при движении стакана, невозможность продать из-за лимитов. При сетевой аварии риск может остаться на бирже, а программа остановится. Без данных и тестов нет оснований заявлять прибыльность. Следующие этапы: воспроизводимый market-data capture/replay, event-driven private stream и L2 snapshot/delta, тесты mock exchange, моделирование очереди/латентности, out-of-sample, независимый аудит. Реализация написана заново, не копия стороннего движка.

## Источники и решения

- MEXC API (Spot): https://mexcdevelop.github.io/apidocs/spot_v3_en/
- MEXC changelog: https://www.mexc.io/api-docs/spot-v3/change-log — переход 10ms -> 50ms с 2026-12-01, ограничения REST.
- Protobuf: https://github.com/mexcdevelop/websocket-proto — wire-compatible подмножество envelope tags 3, 6, 314, 315, типы сообщений сверены с публичной схемой. Указанные структуры написаны вручную на prost; protoc не требуется.
- Hummingbot: https://github.com/hummingbot/hummingbot — концепция maker orders, lifecycle, paper vs live.
- Avellaneda–Stoikov: https://github.com/hummingbot/hummingbot-site/blob/main/docs/strategies/v1-strategies/avellaneda-market-making.md — мотивация inventory risk; модель Avellaneda–Stoikov математически НЕ реализована.
- market-maker-rs: https://github.com/joaquinbejar/market-maker-rs — концепции risk gating, отдельного strategy и execution. Код не заимствован.
