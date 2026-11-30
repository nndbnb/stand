## ЛР8. Набор реального времени MOEX

| Набор | Состав и размещение | Обновление и потребители |
|---|---|---|
| lake.clean.events_rt | Iceberg / Parquet в SeaweedFS, каталог Lakekeeper. event_date, window_start, window_end, SECID, events, entities, qty_sum. Партиция по event_date UTC. | Flink SQL добавляет окончательные результаты окон. Checkpoint не чаще раза в минуту. ClickHouse читает через lake_ice. |
| mart.events_rt | Представление ClickHouse над lake_ice.`clean.events_rt`. | Читает актуальный снимок Iceberg. Панель в дашборде ЛР5 обновляется каждые 60 секунд. В подписи виден конец окна UTC. |
| events_rt_late_*, events_rt_replay_*, events_rt_recovery_* | Изолированные Iceberg-таблицы опытов на копиях реальных событий. Темы moex.tqbr.replay.lr8.*. | Записываются тем же jobs/stream.sql. Живой дашборд читает events_rt. После опыта задания отменяются, таблицы и отчёты остаются для защиты. |

Ожидаемая свежесть при поступающих событиях — размер окна плюс допуск watermark,
время checkpoint и обновления панели. Допуск определяется измерением в NOTES.md.
В отсутствие событий окна могут ждать watermark. Обновившаяся страница показывает
время последнего результата, поэтому остановка источника остаётся видимой.

| Источник | Приёмник | Связь |
|---|---|---|
| MOEX → collector produce | Kafka moex.tqbr.events | Сериализатор Avro ЛР6, схема из Karapace |
| Kafka + Karapace | Flink stream / stream-worker | avro-confluent, время события и WATERMARK |
| Flink | Lakekeeper + SeaweedFS | Iceberg REST / S3, фиксация после checkpoint |
| Flink | data/stream/flink | Состояние и externalized checkpoint, сохраняются при down |
| lake.clean.events_rt | ClickHouse mart.events_rt | DataLakeCatalog / Iceberg |
| ClickHouse | DataLens | Соединение ЛР5, чарт последнего закрытого окна |
| lr8-maintenance | lake.clean.events_rt | Ежедневная компакция и устаревание снимков с защитой восстановления |

SQL с подставленными настройками находится в data/lr8/*.sql. Пароли и .env
хранятся локально. В Git сохраняется параметризованный jobs/stream.sql.
