# DDIA HW4 · Большие данные и NoSQL

[Условие задания](ITMO-DDIA-2026-All-HW-4.md)

## Запуск Hadoop

Из каталога `ddai-hw-4` с запущенным Docker в режиме Linux-контейнеров. Перед первым запуском скопируйте [`.env.example`](.env.example) в `.env`.

```text
docker compose --profile hadoop build namenode
docker compose --profile hadoop up -d
docker compose --profile hadoop wait hadoop-init
docker compose --profile hadoop ps -a
```

Контейнер `hadoop-init` загружает CSV после регистрации трёх DataNode и завершается с кодом `0`. Повторный запуск использует тот же файл. Прогоны выполнены на Hadoop 3.5.0, Temurin 17.0.18 и Docker Engine 29.9.2 (Linux, 12 CPU, 7,7 GiB RAM).

## Часть 1. Hadoop и MapReduce

Один NameNode, три DataNode и YARN с одним NodeManager. Размер блока HDFS — **32 MiB**, фактор репликации — **3**. Файл `/ddia/input/events.csv` занимает около **210 МБ** и содержит около **4,33 млн строк**. Поля CSV — `event_id,user_id,type,produced_at,amount`. Генератор использует seed `20261212` и заменяет каждую 100 000-ю строку на `malformed,row`.

### Размещение блоков

```text
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh layout
```

**Обоснование параметров.** При размере блока 32 MiB файл разделился на шесть полных блоков и один неполный. Так можно проверить размещение реплик на нескольких блоках. При факторе репликации 3 каждый блок хранится на трёх разных DataNode.

![Семь блоков HDFS и адреса реплик](screenshots/hadoop-01-fsck.png)

*Скриншот 1. `fsck` показал `Live_repl=3` для всех семи блоков, адреса трёх DataNode и `Under-replicated blocks: 0`.*

### Сравнение прогонов с combiner и без него

Mapper выдаёт тип события и пару из количества событий и суммы в центах. Reducer складывает пары по типам. Оба прогона YARN используют один входной файл и один reducer.

```text
docker compose run --rm --no-deps hadoop-client bash ../hw4/test/check-mapreduce.sh
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh compare
```

| Combiner | Map output records | Reduce input records | Объём shuffle | MALFORMED_ROWS |
| --- | ---: | ---: | ---: | ---: |
| Выключен | 4 333 945 | 4 333 945 | ≈112 МБ | 43 |
| Включён | 4 333 945 | 35 | 945 байт | 43 |

Локальный тест подтвердил ожидаемые количества событий, суммы и учёт двух битых строк. Итоговые TSV полноразмерных прогонов совпали побайтово.

![Счётчики MapReduce с combiner и без него](screenshots/hadoop-02-combiner.png)

*Скриншот 2. Счётчики обоих прогонов и результат сравнения агрегатов (`Aggregates match`).*

**Вывод.** `Map output records` учитывает записи до локальной агрегации и совпал в обоих прогонах. Combiner сложил количества и суммы по типам на стороне map-задач. На вход reducer поступило 35 частичных агрегатов, а объём переданных данных по счётчику `Reduce shuffle bytes` уменьшился. Reducer выдал те же пять итоговых строк.

В этих прогонах суммарное время map-задач выросло примерно с 45 до 51 с, а время reduce-задачи сократилось с 9,3 до 6,0 с.

### Отказ одного DataNode

#### Гипотеза

Если остановить `datanode3`, на работающих DataNode останется по две реплики каждого блока и задача MapReduce сможет прочитать файл.

#### Ход эксперимента

Проверка репликации и SHA-256 файла до отказа, те же проверки и задача MapReduce после остановки узла, затем возврат узла и проверка восстановления.

```text
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh healthy
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh hash

docker compose --profile hadoop stop datanode3
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh degraded
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh hash
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh degraded-job
docker compose --profile hadoop ps -a datanode3

docker compose --profile hadoop start datanode3
docker compose --profile hadoop exec -T namenode bash ../hw4/experiments.sh healthy
```

Верните DataNode даже при ошибке в ходе проверки.

#### Результаты

| Фаза | Under-replicated blocks | Missing blocks |
| --- | ---: | ---: |
| До остановки | 0 | 0 |
| После остановки `datanode3` | 7 | 0 |
| После возврата `datanode3` | 0 | 0 |

После прогона Compose показал `datanode3` в состоянии `Exited (143)`, а NameNode сообщил о двух доступных и одном недоступном DataNode. SHA-256 файла до и после остановки совпал. Задача `job_1797080964930_0005` завершилась успешно и выдала пять итоговых строк.

[Первый кадр с остановкой узла, семью недореплицированными блоками и совпадающими SHA-256](screenshots/hadoop-03-datanode-recovery.png)

![Результат MapReduce и проверка репликации после возврата DataNode](screenshots/hadoop-03-datanode-recovery2.png)

*Скриншот 3. Результат MapReduce при остановленном `datanode3` и проверка репликации после возврата узла.*

## Часть 2. ClickHouse

### Запуск

Добавьте недостающие настройки ClickHouse из `.env.example` в локальный `.env`. `CLICKHOUSE_DEFAULT_PASSWORD` используется для административной проверки, `CLICKHOUSE_ANALYST_PASSWORD` — для трёх аналитических запросов. Значение для аналитика в примере соответствует SHA-256-хешу из `02_users.sql`. После изменения `.env` повторите команду запуска.

```text
docker compose --profile clickhouse up -d --wait --wait-timeout 180
```

ClickHouse 26.8.54.12 доступен на `localhost:8123` по HTTP и `localhost:9000` по нативному протоколу. На новом томе по порядку выполняются `01_schema.sql`, `02_users.sql` и `03_seed.sql`. При повторном запуске сохраняются таблица и данные. Для отдельного чистого прогона сначала остановите текущий ClickHouse, затем запустите профиль с новым именем проекта Compose через `-p`. Новый проект получит собственный том.

Для аналитических запросов используется отдельный пользователь `analyst_ro`. В SQL хранится SHA-256-хеш его демонстрационного пароля. У пользователя есть `SELECT` на `default.events`, профиль `readonly=1`, лимиты памяти 2 000 000 000 байт и времени запроса 30 с, квота 100 запросов за час.

### Схема и данные

В `events` используется MergeTree. `PARTITION BY toYYYYMM(event_time)` делит данные по месяцам. `ORDER BY (event_type, toDate(event_time))` упорядочивает строки внутри частей сначала по типу, затем по календарной дате. Разреженный первичный индекс использует этот порядок для пропуска гранул при подходящих фильтрах, например при отборе `purchase`. Почасовая агрегация вычисляется по исходному `event_time`.

Seed вставляет 10 млн событий за сентябрь–ноябрь 2026 года с `user_id` от 1 до 100 000. Целевые доли типов `view`, `click`, `add_to_cart`, `purchase`, `refund` — 50%, 25%, 13%, 10% и 2%. У просмотров и кликов сумма равна нулю. Большинство остальных сумм по модулю попадает в диапазон от 1 до 50, крупные суммы встречаются реже. Возвраты имеют отрицательный знак.

### Запросы

Встроенный клиент берёт пользователя `analyst_ro` из `analyst-client.xml` и его пароль из окружения контейнера. Ключ `--echo` показывает SQL перед результатом. Первый запрос возвращает 10 920 строк. Клиент выводит первые и последние пять строк и указывает полный размер результата. Профиль разрешает менять только параметр отображения `output_format_pretty_max_rows` в режиме `readonly=1`.

```text
docker compose --profile clickhouse exec -T clickhouse clickhouse-client --config-file analyst-client.xml --echo --format PrettyCompactNoEscapes --output_format_pretty_max_rows=10 --queries-file queries/01_events_by_hour.sql
docker compose --profile clickhouse exec -T clickhouse clickhouse-client --config-file analyst-client.xml --echo --format PrettyCompactNoEscapes --queries-file queries/02_top_buyers.sql
docker compose --profile clickhouse exec -T clickhouse clickhouse-client --config-file analyst-client.xml --echo --format PrettyCompactNoEscapes --queries-file queries/03_amount_quantiles.sql
```

![Количество событий по часу и типу](screenshots/clickhouse-01-events-by-hour.png)

*Скриншот 1. Почасовые счётчики за первый и последний час периода. Полный результат содержит 10 920 строк.*

![Топ-10 пользователей по сумме покупок](screenshots/clickhouse-02-top-buyers.png)

*Скриншот 2. Десять пользователей в порядке убывания суммарной стоимости покупок.*

![Квантили суммы по странам](screenshots/clickhouse-03-amount-quantiles.png)

*Скриншот 3. Квантили суммы по шести странам. В каждом массиве значения расположены в порядке p50, p90, p99.*

### Проверка

Проверка схемы, данных и прав выполняется под `default` с паролем из окружения контейнера.

```text
docker compose --profile clickhouse exec -T clickhouse clickhouse-client --user default --queries-file queries/verify.sql
```

На стенде загружено 10 000 000 строк с 1 сентября по 30 ноября 2026 года. Проверка подтвердила диапазон `user_id` от 1 до 100 000 и нулевую сумму у всех просмотров и кликов. Все три запроса выполнены под `analyst_ro`, попытка записи получила `ACCESS_DENIED`, а действующая квота составила 100 запросов за 3600 секунд. После перезапуска на томе осталось 10 000 000 строк.

## Часть 3. Redis

### Запуск

```text
docker compose --profile redis up -d --wait redis
docker compose --profile redis --profile redis-tools build leaderboard
docker compose --profile redis run --rm leaderboard inspect redis 6379
```

Redis 8.6.10 слушает порт 6379 внутри сети Compose. Для журнала AOF используется именованный том `redis-data` и режим `appendfsync everysec`. Лимит Redis — **128 MiB** при лимите контейнера **384 MiB**, что оставляет память для буферов и фоновых операций AOF.

Выбрана политика `allkeys-lru`. Redis может вытеснить давно не использовавшийся ключ. В нашем сценарии один ключ содержит весь рейтинг, поэтому при вытеснении целиком пропадёт таблица баллов. Дополнительный `ZADD` после вытеснения создаст её с одним участником.

![Конфигурация Redis, AOF и память](screenshots/redis-01-config.png)

*Скриншот 1. Redis 8.6.10, AOF с синхронизацией раз в секунду, лимит памяти 128 MiB и политика `allkeys-lru`.*

### Прогон leaderboard

```text
docker compose --profile redis run --rm leaderboard load redis 6379 10000 8 1000 20261213 10
```

После адреса и порта указываются число операций, число параллельных исполнителей, число участников, seed и размер топа. Клиент на Java 17 использует Jedis 7.2.0. Он открывает одно соединение на исполнителя и обновляет баллы командой `ZADD`. Каждый прогон создаёт отдельный ключ, а после записи клиент читает топ командой `ZREVRANGE`. Замер охватывает нагрузочные записи, включая запуск исполнителей и установку их соединений. Процентили рассчитаны по длительности успешных вызовов `ZADD`.

### Результаты

При восьми исполнителях прошли все 10 000 операций. Первые записи добавили 1 000 участников, ещё 9 000 записей пришлись на существующих участников. Прогон занял около 0,40 с, или 24 900 операций/с. Задержки p50, p95 и p99 составили примерно 0,30, 0,43 и 0,51 мс.

До и после нагрузки `evicted_keys` оставался равен 0, использованная память выросла примерно с 1,68 до 1,74 МБ, а размер AOF — с 2,08 до 3,12 МБ. Контрольный набор показал порядок `carol, bob, alice` с двумя баллами по 45 и порядок `alice, carol, bob` после повышения балла Alice до 70. После пересоздания контейнера с тем же томом предыдущий рейтинг сохранил 1 000 участников.

![Параметры и метрики нагрузочного прогона Redis](screenshots/redis-02-load.png)

*Скриншот 2. Параметры нагрузки, 10 000 успешных операций, задержки и конфигурация Redis до и после прогона.*

![Топ-10 и проверка ранжирования Redis](screenshots/redis-03-ranking.png)

*Скриншот 3. Топ-10 из 1 000 участников, порядок при равных баллах и изменение места Alice после обновления балла.*
