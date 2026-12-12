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
| Выключен | 4 333 945 | 4 333 945пере | ≈112 МБ | 43 |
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
