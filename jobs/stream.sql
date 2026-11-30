-- ЛР8, вариант 12. Шаблон выполняет jobs/lr8.py start через SQL-клиент Flink.
-- Значения {{...}} подставляются из .env и измерений data/lr8/latency.json.
SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = '{{JOB_NAME}}';
SET 'execution.checkpointing.interval' = '60 s';
SET 'execution.checkpointing.min-pause' = '60 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'table.exec.source.idle-timeout' = '60 s';
{{RECOVERY}}

CREATE CATALOG lake WITH (
  'type' = 'iceberg', 'catalog-type' = 'rest',
  'uri' = '{{CATALOG_URI}}', 'warehouse' = '{{CATALOG_WAREHOUSE}}',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = '{{S3_ENDPOINT}}', 's3.path-style-access' = 'true',
  's3.access-key-id' = '{{S3_ACCESS_KEY}}', 's3.secret-access-key' = '{{S3_SECRET_KEY}}',
  'client.region' = '{{S3_REGION}}'
);

-- У RegistryAvroFormatFactory Flink 2.1 используется legacy mapping:
-- TIMESTAMP(3) соответствует Avro timestamp-millis. Сессия работает в UTC.
-- Остальные поля writer schema разрешаются через реестр по ID сообщения.
CREATE TEMPORARY TABLE events_src (
  event_key STRING, event_time TIMESTAMP(3), received_at STRING,
  `source` STRING, SECID STRING, BOARDID STRING,
  BID DOUBLE, OFFER DOUBLE, `LAST` DOUBLE, QTY BIGINT, `VALUE` DOUBLE,
  WATERMARK FOR event_time AS event_time - INTERVAL '{{WATERMARK_SECONDS}}' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = '{{TOPIC}}',
  'properties.bootstrap.servers' = '{{BROKER_BOOTSTRAP}}',
  'properties.group.id' = '{{GROUP}}', 'scan.startup.mode' = 'earliest-offset',
  'format' = 'avro-confluent', 'avro-confluent.url' = '{{REGISTRY_URL}}',
  'scan.watermark.idle-timeout' = '60 s'
);

CREATE TABLE IF NOT EXISTS lake.clean.{{TABLE}} (
  event_date DATE, window_start TIMESTAMP(3), window_end TIMESTAMP(3),
  SECID STRING, events BIGINT, entities BIGINT, qty_sum BIGINT
) PARTITIONED BY (event_date) WITH ('format-version' = '2', 'write.format.default' = 'parquet');

CREATE TEMPORARY VIEW valid_events AS
SELECT * FROM events_src
WHERE event_key IS NOT NULL AND event_key <> '' AND event_time IS NOT NULL
  AND SECID IS NOT NULL AND SECID <> '' AND BOARDID = 'TQBR' AND `source` = 'moex'
  AND (`LAST` IS NOT NULL OR BID IS NOT NULL OR OFFER IS NOT NULL
       OR QTY IS NOT NULL OR `VALUE` IS NOT NULL);

-- Итог закрытого окна записывается один раз, промежуточных UPDATE нет.
-- Повторная публикация event_key источником учитывается повторно; это отдельно
-- измеряется при сверке с очисткой ЛР7, которая устраняет повторы.
INSERT INTO lake.clean.{{TABLE}}
SELECT CAST(window_start AS DATE), CAST(window_start AS TIMESTAMP(3)),
       CAST(window_end AS TIMESTAMP(3)), SECID,
       COUNT(*), COUNT(DISTINCT BOARDID, SECID), COALESCE(SUM(QTY), CAST(0 AS BIGINT))
FROM TABLE(TUMBLE(TABLE valid_events, DESCRIPTOR(event_time),
                  INTERVAL '{{WINDOW_SECONDS}}' SECOND))
GROUP BY window_start, window_end, SECID;
