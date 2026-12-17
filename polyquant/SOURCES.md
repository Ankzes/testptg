# Внешние исследования и реализация

Все цифры ниже приведены по публикациям авторов. В этой работе их результаты не воспроизводились. Ссылки ведут на ветви репозиториев, короткие SHA относятся к просмотренным файлам Git (blob). Сторонний код из этих проектов не копировался и не запускался.

## Исполнение

- [MrFadiAi, arbitrage-service.ts](https://github.com/MrFadiAi/Polymarket-bot/blob/main/src/services/arbitrage-service.ts#L1498-L1606), `9e7e2c5c`, MIT. Последовательные FOK с ценовыми ограничениями оставляют открытую ногу при отказе второй. Полезные проверки — повторное чтение балансов, ограничение Merge меньшим остатком, поиск и ликвидация дисбаланса после Merge. Оценка прибыли как произведения исходного спреда на число комплектов игнорирует расхождение с фактическими денежными потоками.
- [ethanterrero, scanner](https://github.com/ethanterrero/Polymarket-Arbitrage-Bot/blob/main/crates/arb-scanner/src/lib.rs#L84), [strategy](https://github.com/ethanterrero/Polymarket-Arbitrage-Bot/blob/main/crates/arb-strategy/src/lib.rs#L257), [executor](https://github.com/ethanterrero/Polymarket-Arbitrage-Bot/blob/main/crates/arb-executor/src/lib.rs#L250), `ab2a29d3`, `566b14b1`, `eab98f46`. Подходы для сравнения — постраничный поиск рынков, VWAP на одинаковой глубине обеих ног, параллельная отправка. Нелинейную комиссию нужно интегрировать по исполнениям. Два успешных ответа не подтверждают фактический размер сделки. README описывает подпись V1, корневая LICENSE не найдена.

## Проверки гипотез

- [redasm, T0](https://github.com/redasm/PolymarketBot/blob/master/doc/en/research-findings.md#L38), [replay](https://github.com/redasm/PolymarketBot/blob/master/doc/en/backtesting.md#L142), `4c722a33`, `4e2bf9f1`, MIT. Автор получил 4 667 кажущихся возможностей при склейке разреженных снимков. На семи сутках тиков после исключения пересечённых стаканов осталось ноль чистых положительных сигналов. Это аргумент за проверку целостности и задержек, без переноса числа сделок на другой период или версию протокола.
- tlafargue, [положение в очереди](https://github.com/tlafargue/polymarket-research/blob/main/studies/2026-06-22-market-making-killshot.md), `13b1ba1e`. Один час 17 июня 2026 года. При спреде до 2 центов оценка по движению midpoint через 60 секунд меняется с +0,17 до −0,33 цента за токен при переходе от каждого касания к исполнению после очереди. Это косвенная оценка, без гарантии выхода по midpoint.
- [Калибровка](https://github.com/tlafargue/polymarket-research/blob/main/studies/2026-06-10-calibration-pilot.md), `3e12f14f`. Авторы не нашли устойчивого торгуемого смещения на горизонтах от 1 до 24 часов. Выборка зависит от доступной глубины истории. Для crypto 5m/15m нужна отдельная проверка.
- [Пилот выплат за ликвидность](https://github.com/tlafargue/polymarket-research/blob/main/studies/2026-07-09-rewards-pilot-live.md), `bb4878d8`. На пяти рынках при семи исполнениях оценённые потери превысили полученные выплаты примерно в 2,4 раза. Liquidity rewards и maker rebates учитываются раздельно. Коэффициенты пилота нельзя применять к стратегии C. Корневая LICENSE у tlafargue не найдена.

## Исторические данные

Проверены описания наборов, без загрузки и валидации самих массивов.

| Источник | Область применения и ограничения |
|---|---|
| [PMData / mileswangs](https://github.com/mileswangs/polymarket-historical-data), `d5d01fc6`. Данные CC BY 4.0 с атрибуцией PMData, код MIT | Автор сообщает о 4 032 BTC 5m рынках за 8–21 августа 2026 года, двух WS-потоках, сделках, Chainlink и TWAP. С 14 августа 60-секундная TWAP воспроизводит 2 263 из 2 265 исходов. Требуются проверка правил каждого контракта, границ периода усреднения, пропусков и дублей. Для TWAP нужна модель оставшейся части среднего с учётом уже накопленной суммы. |
| [Marketlens, https://marketlens.trade](https://github.com/marketlenstrade/polymarket-historical-data#data-format), `a71ecc6f`. Данные CC BY 4.0 | В compact Parquet изменения между сделками свёрнуты. Поле is_reseed указывает повторную инициализацию. Нельзя восстановить все промежуточные очереди и длительность коротких окон. Лента Binance не подтверждает расчёт по Chainlink. |

Перед объединением с собственной записью надо проверить порядок событий, полноту активных и закрывшихся рынков, версию протокола, правила комиссий и момент доступности каждого поля. Выигравший исход допустим только как отложенная метка.

## Недоступные материалы

Сеть среды вернула HTTP 403 для [arXiv 2508.03474](https://arxiv.org/abs/2508.03474) и доступа к домену X при попытке открыть [@0xKorens](https://x.com/0xKorens/status/2133229207522005335). Остальные ссылки X пропущены. Полного проверенного адреса кошелька нет, атрибуцию сделок, долю maker и вклад rebates подтвердить нельзя. Указанные пользователем показатели в расчёты не входят.

## Сверка 17 декабря 2026 UTC

- [Образцы 49986475246](https://github.com/Ankzes/testptg/actions/runs/49986475246) и [повторная сверка 49987045789](https://github.com/Ankzes/testptg/actions/runs/49987045789). В fixtures/public-49986475246.json сохранены поля четырёх реальных ответов Gamma, CLOB и примеры сообщений. Это выборка, полные небольшие ответы доступны в артефактах пять дней. BTC и ETH 5m/15m имели v2, itode=true, при этом ни длительности sd, ни secondsDelay, ни takerDelayMs в этих ответах не было. У пятиминутных контрактов минимальный тик CLOB расходился с Gamma. Они остаются наблюдаемыми, симуляция при конфликте запрещена.
- [Описание CLOB](https://docs.polymarket.com/api-reference/markets/get-clob-market-info) называет для itode окно 250 ms. [Changelog](https://docs.polymarket.com/changelog/predictions) отдельно для crypto указывает 150 ms и плановое снижение до 100 ms 18.12.2026 в 15:00–16:00 UTC. Для других рынков режим не меняется. Флаг не кодирует длительность. У отдельного /markets на BTC 5m получено seconds_delay=0 при itode=true. Это поле не используется. [Gamma SDK](https://github.com/Polymarket/py-sdk/blob/8d7f6a75524375a5fcbf08cea9d137c0d262021a/src/polymarket/models/gamma/market.py) задаёт takerDelayMs в миллисекундах, secondsDelay устарел. [Типы CLOB](https://github.com/Polymarket/clob-client-v2/blob/7e4d142c1bfb0b76704cf9b3b403761c07dcfae3/src/types/clob.ts) задают sd в секундах.
- [NEX](https://docs.polymarket.com/nex/market-feed-sequencing) и [торговые правила](https://docs.polymarket.com/nex/trading-reference). В образце первый снимок не имел курсора, две зеркальные дельты одного изменения имели общий epoch и seq. У SELL был пустой transaction_hash. Без пригодного идентификатора Paper не начисляет исполнение. Биржевой hash не используется как счётчик.
- [Комиссии](https://docs.polymarket.com/trading/fees) заданы в USDC. В четырёх ответах fd.e=1, fd.to=true, fd.r=0.05 у BTC и 0.01 у ETH. Это параметры наблюдавшихся рынков. Округление вверх до пяти знаков остаётся допущением симулятора, точность удержания по каждому fill не подтверждена. [Maker rebates](https://docs.polymarket.com/programs/maker-rebates) зависят от допуска и взвешенного объёма за 30 дней. Параметры Gamma не доказывают начисление, поэтому доход от rebates не включён.
- [Переход RTDS на PolyBolt](https://docs.polymarket.com/migrate/rtds-to-polybolt). Публичные подписки RTDS на crypto_prices_chainlink не дали подтверждённых обновлений в проверках. По документации новый канал требует аутентификации и ключа Chainlink. У всех четырёх проверенных рынков расчёт по 60-секундному TWAP, поэтому точечная модель C отклоняет их даже при наличии spot-цены.
