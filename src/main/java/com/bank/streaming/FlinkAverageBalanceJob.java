package com.bank.streaming;

import com.bank.streaming.model.*;
import com.bank.streaming.sync.SyncBalanceLookupFunction;
import com.bank.streaming.async.AsyncBalanceLookupFunction;
import com.bank.streaming.functions.AverageBalanceProcessFunction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Properties;

public class FlinkAverageBalanceJob {
        static Logger logger = org.slf4j.LoggerFactory.getLogger(FlinkAverageBalanceJob.class);
    public static void main(String[] args) throws Exception {
        System.out.println("Starting Flink Average Balance Job...");
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000L);
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");
        // Respect an environment override so local dev clusters with few slots can run the job.
        // Set FLINK_PARALLELISM=4 (or desired) in the docker-compose or environment to increase.
        int parallelism = Integer.parseInt(System.getenv().getOrDefault("FLINK_PARALLELISM", "1"));
        env.setParallelism(parallelism);

        // RocksDB state backend (in production use s3://..)
        env.setStateBackend(new EmbeddedRocksDBStateBackend());
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");

        // Kafka source: transactions topic
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("transactions")
                .setGroupId("avg-balance-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        logger.info("Kafka source: " + kafkaSource.toString());
        System.out.println("avg-balance-consumer kafka source: " + kafkaSource.toString());
        DataStream<String> raw = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");
        logger.info("Message read from Kafka source: " + raw.toString());

        final ObjectMapper mapper = new ObjectMapper();
        String insertSql = "INSERT INTO transactions (transaction_id, account_id, txn_ts, amount, type) " +
                "VALUES (?, ?, ?, ?, ?);";

        DataStream<Transaction> txs = raw.map(json -> mapper.readValue(json, Transaction.class)).returns(Transaction.class)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                        .withTimestampAssigner((tx, ts) -> tx.txnTs)
                );
                txs.addSink(JdbcSink.sink(
                insertSql,
                (ps, s) -> {
                    ps.setString(1, s.transactionId);
                    ps.setString(2, s.accountId);
                    ps.setDouble(3, s.txnTs);
                    ps.setDouble(4, s.amount);
                    ps.setString(5, s.type);
                },
                JdbcExecutionOptions.builder().withBatchSize(1).withBatchIntervalMs(5).withMaxRetries(3).build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:postgresql://postgres:5432/core")
                        .withDriverName("org.postgresql.Driver")
                        .withUsername("flink")
                        .withPassword("flink")
                        .build()
        )).name("postgres-insert-sink").setParallelism(1);
        System.out.println("avg-balance-consumer : Transaction Stream" + txs.toString());
        
 // Async DB lookup (non-blocking). Replace JDBC URL with container host.
        DataStream<TransactionWithBalance> enriched = AsyncDataStream.unorderedWait(
                txs,
                new AsyncBalanceLookupFunction("jdbc:postgresql://postgres:5432/core", "flink", "flink"),
                5000, // timeout ms
                java.util.concurrent.TimeUnit.MILLISECONDS,
                100 // capacity
        ).setParallelism(parallelism);
        enriched.map(e -> { System.out.println("ENRICHED: " + e.tx.toString()+" "+e.initialBalance); return e; });
        // Key by accountId and compute averages
        DataStream<AverageBalanceSnapshot> snapshots = enriched
                .keyBy(twb -> twb.tx.accountId)
                .process(new AverageBalanceProcessFunction());
        snapshots.map(agg -> { System.out.println("Aggregated SNAPSHOT: " + agg.accountId+" "+agg.periodType+" "+agg.periodKey+" "+agg.averageBalance+" "+agg.windowStart+" "+agg.windowEnd); return agg; });
        // Sink 1: Postgres upsert for API
        String upsertSql = "INSERT INTO account_avg_balance (account_id, period, avg_balance, window_start, window_end) " +
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT (account_id, period) DO UPDATE SET avg_balance = EXCLUDED.avg_balance, window_start = EXCLUDED.window_start, window_end = EXCLUDED.window_end;";

        snapshots.addSink(JdbcSink.sink(
                upsertSql,
                (ps, s) -> {
                    ps.setString(1, s.accountId);
                    ps.setString(2, s.periodType);
                    ps.setDouble(3, s.averageBalance);
                    ps.setLong(4, s.windowStart);
                    ps.setLong(5, s.windowEnd);
                },
                JdbcExecutionOptions.builder().withBatchSize(1).withBatchIntervalMs(5).withMaxRetries(3).build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:postgresql://postgres:5432/core")
                        .withDriverName("org.postgresql.Driver")
                        .withUsername("flink")
                        .withPassword("flink")
                        .build()
        )).name("postgres-upsert-sink").setParallelism(1);
       /** // Synchronous DB lookup (blocking) using SyncBalanceLookupFunction for simpler local testing.
        com.bank.streaming.sync.SyncBalanceLookupFunction syncLookup =
                new com.bank.streaming.sync.SyncBalanceLookupFunction("jdbc:postgresql://postgres:5432/core", "flink", "flink");
        DataStream<TransactionWithBalance> enriched = txs.map(syncLookup).name("sync-balance-lookup").setParallelism(parallelism);
        enriched = enriched.map(e -> { System.out.println("ENRICHED: " + e.tx.toString()+" "+e.initialBalance); return e; }).name("debug-enriched");
        // Key by accountId and compute averages
        DataStream<AverageBalanceSnapshot> snapshots = enriched
                .keyBy(twb -> twb.tx.accountId)
                .process(new AverageBalanceProcessFunction());
        snapshots.map(agg -> { System.out.println("Aggregated SNAPSHOT: " + agg.accountId+" "+agg.periodType+" "+agg.periodKey+" "+agg.averageBalance+" "+agg.windowStart+" "+agg.windowEnd); return agg; });
        // Sink 1: Postgres upsert for API
        String upsertSql = "INSERT INTO account_avg_balance (account_id, period, avg_balance, window_start, window_end) " +
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT (account_id, period) DO UPDATE SET avg_balance = EXCLUDED.avg_balance, window_start = EXCLUDED.window_start, window_end = EXCLUDED.window_end;";

        snapshots.addSink(JdbcSink.sink(
                upsertSql,
                (ps, s) -> {
                    ps.setString(1, s.accountId);
                    ps.setString(2, s.periodType);
                    ps.setDouble(3, s.averageBalance);
                    ps.setLong(4, s.windowStart);
                    ps.setLong(5, s.windowEnd);
                },
                JdbcExecutionOptions.builder().withBatchSize(1).withBatchIntervalMs(5).withMaxRetries(3).build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:postgresql://postgres:5432/core")
                        .withDriverName("org.postgresql.Driver")
                        .withUsername("flink")
                        .withPassword("flink")
                        .build()
        )).name("postgres-upsert-sink").setParallelism(1);
         */

        // Sink 2: publish JSON to Kafka avg-balances topic for Kafka Connect -> StarRocks
        // KafkaSink<AverageBalanceSnapshot> kafkaSink = KafkaSink.<AverageBalanceSnapshot>builder()
        //         .setBootstrapServers("kafka:9092")
        //         .setRecordSerializer(KafkaRecordSerializationSchema.<AverageBalanceSnapshot>builder()
        //                 .setTopic("avg-balances")
        //                 .setKeySerializationSchema((AverageBalanceSnapshot element) -> 
        //                     (element.accountId + "|" + element.periodType + "|" + element.periodKey).getBytes(StandardCharsets.UTF_8))
        //                 .setValueSerializationSchema((AverageBalanceSnapshot element) -> {
        //                     try {
        //                         return mapper.writeValueAsBytes(new HashMap<String, Object>() {{
        //                             put("account_id", element.accountId);
        //                             put("period_type", element.periodType);
        //                             put("period_key", element.periodKey);
        //                             put("avg_balance", element.averageBalance);
        //                             put("window_start", element.windowStart);
        //                             put("window_end", element.windowEnd);
        //                         }});
        //                     } catch (Exception e) {
        //                         throw new RuntimeException(e);
        //                     }
        //                 })
        //                 .build()
        //         )
        //         .build();

        // snapshots.sinkTo(kafkaSink).name("kafka-avg-producer");

        env.execute("Average Balance Multi-Granularity Job (async lookup + RocksDB TTL)");
    }
}
