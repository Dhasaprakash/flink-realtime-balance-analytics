flink-avg-balance-project/
├─ docker-compose.yml
├─ init.sql
├─ pom.xml
├─ build.sh
├─ submit_job.sh
├─ produce_events.py
├─ connect/
│   └─ starrocks-jdbc-sink.json
└─ src/
   └─ main/
      └─ java/com/bank/streaming/
         ├─ model/
         │   ├─ Transaction.java
         │   ├─ TransactionWithBalance.java
         │   └─ AverageBalanceSnapshot.java
         ├─ async/
         │   └─ AsyncBalanceLookupFunction.java
         ├─ functions/
         │   └─ AverageBalanceProcessFunction.java
         └─ FlinkAverageBalanceJob.java


<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.bank.streaming</groupId>
  <artifactId>flink-avg-balance</artifactId>
  <version>0.1.0</version>
  <properties>
    <java.version>17</java.version>
    <flink.version>1.19.0</flink.version>
    <scala.binary.version>2.12</scala.binary.version>
  </properties>
  <dependencies>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-streaming-java_${scala.binary.version}</artifactId>
      <version>${flink.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-connector-kafka_${scala.binary.version}</artifactId>
      <version>${flink.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-statebackend-rocksdb_${scala.binary.version}</artifactId>
      <version>${flink.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-connector-jdbc</artifactId>
      <version>${flink.version}</version>
    </dependency>
    <dependency>
      <groupId>org.postgresql</groupId>
      <artifactId>postgresql</artifactId>
      <version>42.6.0</version>
    </dependency>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>3.4.0</version>
    </dependency>
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>2.15.2</version>
    </dependency>
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-log4j12</artifactId>
      <version>1.7.36</version>
    </dependency>
  </dependencies>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-shade-plugin</artifactId>
        <version>3.3.0</version>
        <executions>
          <execution>
            <phase>package</phase>
            <goals><goal>shade</goal></goals>
            <configuration>
              <createDependencyReducedPom>false</createDependencyReducedPom>
              <transformers>
                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                  <mainClass>com.bank.streaming.FlinkAverageBalanceJob</mainClass>
                </transformer>
              </transformers>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>


version: "3.8"
services:
  zookeeper:
    image: wurstmeister/zookeeper:3.4.6
    ports: ["2181:2181"]

  kafka:
    image: wurstmeister/kafka:2.13-2.8.0
    ports: ["9092:9092"]
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    depends_on: ["zookeeper"]

  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: flink
      POSTGRES_PASSWORD: flink
      POSTGRES_DB: core
    ports: ["5432:5432"]
    volumes:
      - ./init.sql:/docker-entrypoint-initdb.d/init.sql

  flink-jobmanager:
    image: flink:1.19-scala_2.12
    environment:
      - JOB_MANAGER_RPC_ADDRESS=flink-jobmanager
    ports: ["8081:8081"]
    command: jobmanager
    depends_on: ["kafka","postgres"]
    volumes:
      - ./target:/opt/flink/usrlib

  flink-taskmanager:
    image: flink:1.19-scala_2.12
    depends_on: ["flink-jobmanager"]
    environment:
      - JOB_MANAGER_RPC_ADDRESS=flink-jobmanager
    command: taskmanager
    volumes:
      - ./target:/opt/flink/usrlib
      - ./flink-state:/flink-state

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports: ["8082:8080"]
    environment:
      - KAFKA_CLUSTERS_0_NAME=local
      - KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092
      - KAFKA_CLUSTERS_0_ZOOKEEPER=zookeeper:2181
    depends_on: ["kafka"]

  adminer:
    image: adminer
    ports: ["8083:8080"]
    depends_on: ["postgres"]

  connect:
    image: confluentinc/cp-kafka-connect:7.4.0
    ports: ["8085:8083"]
    depends_on: ["kafka","postgres"]
    environment:
      CONNECT_BOOTSTRAP_SERVERS: "kafka:9092"
      CONNECT_REST_ADVERTISED_HOST_NAME: "connect"
      CONNECT_GROUP_ID: "connect-cluster"
      CONNECT_CONFIG_STORAGE_TOPIC: "connect-configs"
      CONNECT_OFFSET_STORAGE_TOPIC: "connect-offsets"
      CONNECT_STATUS_STORAGE_TOPIC: "connect-status"
      CONNECT_KEY_CONVERTER: "org.apache.kafka.connect.json.JsonConverter"
      CONNECT_VALUE_CONVERTER: "org.apache.kafka.connect.json.JsonConverter"
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_REST_PORT: 8083
    volumes:
      - ./connectors:/usr/share/java

  starrocks-fe:
    image: starrocks/fe:3.1.0
    hostname: starrocks-fe
    ports: ["9030:9030","8040:8040"]
    command: ["/opt/starrocks/fe/bin/start_fe.sh"]

  starrocks-be:
    image: starrocks/be:3.1.0
    hostname: starrocks-be
    ports: ["9060:9060","8030:8030"]
    depends_on: ["starrocks-fe"]
    command: ["/opt/starrocks/be/bin/start_be.sh"]


postgres ddl

CREATE TABLE IF NOT EXISTS account_balance (
  account_id VARCHAR(50) PRIMARY KEY,
  current_balance DOUBLE PRECISION DEFAULT 0
);

CREATE TABLE IF NOT EXISTS account_avg_balance (
  account_id VARCHAR(50),
  period VARCHAR(20),
  avg_balance DOUBLE PRECISION,
  window_start BIGINT,
  window_end BIGINT,
  PRIMARY KEY (account_id, period)
);


{
  "name": "starrocks-jdbc-sink",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "tasks.max": "1",
    "topics": "avg-balances",
    "connection.url": "jdbc:mysql://starrocks-fe:9030/finance_db",
    "connection.user": "root",
    "connection.password": "",
    "insert.mode": "upsert",
    "pk.mode": "record_key",
    "pk.fields": "account_id,period_type,period_key",
    "auto.create": "false",
    "auto.evolve": "false",
    "table.name.format": "account_avg_balance",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "key.converter.schemas.enable": "false"
  }
}

## build.sh
#!/usr/bin/env bash
mvn clean package -DskipTests

## submit_job.sh
#!/usr/bin/env bash
JAR=$(ls target/*.jar | head -n1)
if [ -z "$JAR" ]; then
  echo "Build jar first (mvn package)"
  exit 1
fi
docker cp "$JAR" flink-jobmanager:/opt/flink/usrlib/
docker exec -it flink-jobmanager flink run -d /opt/flink/usrlib/$(basename "$JAR")

## produce_events.py
#!/usr/bin/env python3
from kafka import KafkaProducer
import json, time, random, uuid

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

accounts = ["CUST001","CUST002","CUST003","CUST004","CUST005"]

def send_tx(account):
    tx = {
        "transactionId": str(uuid.uuid4()),
        "accountId": account,
        "txnTs": int(time.time() * 1000),
        "amount": round(random.uniform(-2000, 3000), 2),
        "type": "CREDIT" if random.random() > 0.3 else "DEBIT"
    }
    producer.send("transactions", tx)
    print("sent", tx)

if __name__ == "__main__":
    for i in range(200):
        send_tx(random.choice(accounts))
        time.sleep(0.5)

# Readme
# 1. Start environment
docker-compose up -d

# 2. Build Flink job
./build.sh

# 3. Create Kafka topics
docker exec -it kafka bash -c "kafka-topics.sh --create --topic transactions --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1"
docker exec -it kafka bash -c "kafka-topics.sh --create --topic avg-balances --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1"

# 4. Submit Flink job
./submit_job.sh

# 5. Produce test transactions
python produce_events.py

# 6. Inspect Postgres via Adminer: http://localhost:8083
# 7. Monitor Kafka topics via Kafka-UI: http://localhost:8082
# 8. Deploy Kafka Connect sink for StarRocks:
curl -X POST -H "Content-Type: application/json" --data @connect/starrocks-jdbc-sink.json http://localhost:8085/connectors


Java classes

package com.bank.streaming.model;

import java.io.Serializable;

public class Transaction implements Serializable {
    public String transactionId;
    public String accountId;
    public long txnTs; // epoch millis
    public double amount; // positive credit; negative debit acceptable
    public String type; // "CREDIT"|"DEBIT"

    public Transaction() {}
}


package com.bank.streaming.model;

import java.io.Serializable;

public class TransactionWithBalance implements Serializable {
    public Transaction tx;
    public Double initialBalance; // null if not found

    public TransactionWithBalance() {}
    public TransactionWithBalance(Transaction tx, Double initialBalance) {
        this.tx = tx;
        this.initialBalance = initialBalance;
    }
}


package com.bank.streaming.model;

import java.io.Serializable;

public class AverageBalanceSnapshot implements Serializable {
    public String accountId;
    public String periodType; // DAILY, WEEKLY, ...
    public String periodKey;  // e.g., 2025-10-22
    public double averageBalance;
    public long windowStart;
    public long windowEnd;

    public AverageBalanceSnapshot() {}
    public AverageBalanceSnapshot(String accountId, String periodType, String periodKey, double averageBalance, long windowStart, long windowEnd) {
        this.accountId = accountId;
        this.periodType = periodType;
        this.periodKey = periodKey;
        this.averageBalance = averageBalance;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
    }
}

package com.bank.streaming.async;

import com.bank.streaming.model.Transaction;
import com.bank.streaming.model.TransactionWithBalance;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;

import java.sql.*;
import java.util.Collections;
import java.util.concurrent.*;

public class AsyncBalanceLookupFunction extends RichAsyncFunction<Transaction, TransactionWithBalance> {

    private transient ExecutorService executor;
    private String jdbcUrl;
    private String username;
    private String password;

    public AsyncBalanceLookupFunction(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) {
        executor = Executors.newFixedThreadPool(10);
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void asyncInvoke(Transaction input, ResultFuture<TransactionWithBalance> resultFuture) {
        CompletableFuture.supplyAsync(() -> {
            Double balance = null;
            try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                 PreparedStatement ps = conn.prepareStatement("SELECT current_balance FROM account_balance WHERE account_id = ?")) {
                ps.setString(1, input.accountId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) balance = rs.getDouble(1);
                }
            } catch (SQLException e) {
                // log and return null; we prefer processing with zero if DB errors
                System.err.println("Async DB lookup failed: " + e.getMessage());
            }
            return new TransactionWithBalance(input, balance);
        }, executor).whenComplete((res, ex) -> {
            if (ex != null) {
                // return record with null initialBalance (means treat as 0)
                resultFuture.complete(Collections.singleton(new TransactionWithBalance(input, null)));
            } else {
                resultFuture.complete(Collections.singleton(res));
            }
        });
    }

    @Override
    public void close() {
        if (executor != null) executor.shutdown();
    }
}


package com.bank.streaming.functions;

import com.bank.streaming.model.TransactionWithBalance;
import com.bank.streaming.model.AverageBalanceSnapshot;
import com.bank.streaming.model.Transaction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class AverageBalanceProcessFunction extends KeyedProcessFunction<String, TransactionWithBalance, AverageBalanceSnapshot> {

    private transient ValueState<Double> lastBalance;
    private transient ValueState<Long> lastTs;

    // Weighted sum (balance*millis) and duration for current daily period
    private transient MapState<String, Double> weightedSumByDay;
    private transient MapState<String, Long> durationByDay;
    private transient MapState<String, Boolean> timersRegistered;

    private static final long TTL_MILLIS = Duration.ofDays(1).toMillis();

    @Override
    public void open(Configuration parameters) throws Exception {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Time.days(1))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.ReturnExpiredIfNotCleanedUp)
                .build();

        ValueStateDescriptor<Double> lbDesc = new ValueStateDescriptor<>("lastBalance", Double.class, 0.0);
        lbDesc.enableTimeToLive(ttl);
        lastBalance = getRuntimeContext().getState(lbDesc);

        ValueStateDescriptor<Long> tsDesc = new ValueStateDescriptor<>("lastTs", Long.class, 0L);
        tsDesc.enableTimeToLive(ttl);
        lastTs = getRuntimeContext().getState(tsDesc);

        MapStateDescriptor<String, Double> wDesc = new MapStateDescriptor<>("weightedSumByDay", String.class, Double.class);
        wDesc.enableTimeToLive(ttl);
        weightedSumByDay = getRuntimeContext().getMapState(wDesc);

        MapStateDescriptor<String, Long> dDesc = new MapStateDescriptor<>("durationByDay", String.class, Long.class);
        dDesc.enableTimeToLive(ttl);
        durationByDay = getRuntimeContext().getMapState(dDesc);

        MapStateDescriptor<String, Boolean> tDesc = new MapStateDescriptor<>("timers", String.class, Boolean.class);
        tDesc.enableTimeToLive(ttl);
        timersRegistered = getRuntimeContext().getMapState(tDesc);
    }

    @Override
    public void processElement(TransactionWithBalance input, Context ctx, Collector<AverageBalanceSnapshot> out) throws Exception {
        Transaction tx = input.tx;
        String accountId = ctx.getCurrentKey();
        long eventTs = tx.txnTs;

        Double lb = lastBalance.value();
        Long prevTs = lastTs.value();
        if (lb == null) lb = 0.0;
        if (prevTs == null) prevTs = 0L;

        // If no lastBalance and DB provided initialBalance, use it
        if ((prevTs == 0L || lastBalance == null || lastBalance.value() == null || lastTs.value() == 0L) && input.initialBalance != null) {
            lb = input.initialBalance;
            lastBalance.update(lb);
            lastTs.update(eventTs);
            prevTs = eventTs;
            // ensure timers for current event day are registered
            ensureDailyTimer(eventTs, ctx);
            // proceed: treat prior interval as zero-length
        }

        // If we have a previous timestamp strictly before eventTs, accumulate prevBalance * duration across day-splits
        if (prevTs > 0 && eventTs > prevTs) {
            List<Bucket> parts = splitByDay(prevTs, eventTs);
            for (Bucket b : parts) {
                String dayKey = DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC)
                        .format(Instant.ofEpochMilli(b.start));
                String compositeKey = dayKey;
                Double curW = weightedSumByDay.get(compositeKey);
                if (curW == null) curW = 0.0;
                weightedSumByDay.put(compositeKey, curW + (lb * (double) b.duration));
                Long dd = durationByDay.get(compositeKey);
                if (dd == null) dd = 0L;
                durationByDay.put(compositeKey, dd + b.duration);
            }
        }

        // update balance with this transaction
        double newBalance = lb + tx.amount;
        lastBalance.update(newBalance);
        lastTs.update(eventTs);

        // ensure day's timer registered
        ensureDailyTimer(eventTs, ctx);
    }

    private void ensureDailyTimer(long ts, Context ctx) throws Exception {
        ZonedDateTime z = Instant.ofEpochMilli(ts).atZone(ZoneOffset.UTC);
        LocalDate day = z.toLocalDate();
        long dayEnd = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() - 1;
        String timerKey = "DAILY|" + day.toString();
        if (timersRegistered.get(timerKey) == null) {
            timersRegistered.put(timerKey, true);
            long timerTs = dayEnd + Duration.ofMinutes(5).toMillis(); // allowed lateness
            ctx.timerService().registerEventTimeTimer(timerTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AverageBalanceSnapshot> out) throws Exception {
        // iterate timersRegistered: find those with windowEnd + lateness <= timestamp
        List<String> toRemove = new ArrayList<>();
        for (String key : timersRegistered.keys()) {
            String[] parts = key.split("\\|", 2);
            if (parts.length != 2) continue;
            String period = parts[0];
            String dayStr = parts[1];
            if (!"DAILY".equals(period)) continue;
            LocalDate day = LocalDate.parse(dayStr);
            long dayEnd = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() - 1;
            long allowed = Duration.ofMinutes(5).toMillis();
            if (dayEnd + allowed <= timestamp) {
                // compute average
                String compositeKey = dayStr;
                Double weighted = weightedSumByDay.get(compositeKey);
                Long dur = durationByDay.get(compositeKey);
                double avg = 0.0;
                if (weighted != null && dur != null && dur > 0) {
                    avg = weighted / (double) dur;
                } else {
                    // fallback to lastBalance
                    Double lb = lastBalance.value();
                    avg = (lb == null) ? 0.0 : lb;
                }
                AverageBalanceSnapshot snap = new AverageBalanceSnapshot(
                        ctx.getCurrentKey(),
                        "DAILY",
                        dayStr,
                        avg,
                        day.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli(),
                        day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() - 1
                );
                out.collect(snap);

                // cleanup daily state
                weightedSumByDay.remove(compositeKey);
                durationByDay.remove(compositeKey);
                timersRegistered.remove(key);
                toRemove.add(key);
            }
        }
    }

    // split interval [from, to) by day boundaries (UTC)
    private List<Bucket> splitByDay(long fromInclusive, long toExclusive) {
        List<Bucket> out = new ArrayList<>();
        long cur = fromInclusive;
        while (cur < toExclusive) {
            ZonedDateTime z = Instant.ofEpochMilli(cur).atZone(ZoneOffset.UTC);
            long nextDayStart = z.toLocalDate().plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            long end = Math.min(nextDayStart, toExclusive);
            out.add(new Bucket(cur, end, end - cur));
            cur = end;
        }
        return out;
    }

    private static class Bucket { long start; long end; long duration; Bucket(long s,long e,long d){start=s;end=e;duration=d;} }
}


package com.bank.streaming;

import com.bank.streaming.model.*;
import com.bank.streaming.async.AsyncBalanceLookupFunction;
import com.bank.streaming.functions.AverageBalanceProcessFunction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.runtime.state.rocksdb.RocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.*;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer.Semantic;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Properties;

public class FlinkAverageBalanceJob {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000L);
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");
        env.setParallelism(4);

        // RocksDB state backend (in production use s3://..)
        env.setStateBackend(new RocksDBStateBackend("file:///tmp/flink-checkpoints", true));

        // Kafka source: transactions topic
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", "kafka:9092");
        kafkaProps.setProperty("group.id", "avg-balance-consumer");

        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>("transactions", new SimpleStringSchema(), kafkaProps);
        kafkaConsumer.setStartFromLatest();

        DataStream<String> raw = env.addSource(kafkaConsumer);

        final ObjectMapper mapper = new ObjectMapper();

        DataStream<Transaction> txs = raw.map(json -> mapper.readValue(json, Transaction.class)).returns(Transaction.class)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                        .withTimestampAssigner((tx, ts) -> tx.txnTs)
                );

        // Async DB lookup (non-blocking). Replace JDBC URL with container host.
        DataStream<TransactionWithBalance> enriched = AsyncDataStream.unorderedWait(
                txs,
                new AsyncBalanceLookupFunction("jdbc:postgresql://postgres:5432/core", "flink", "flink"),
                5000, // timeout ms
                java.util.concurrent.TimeUnit.MILLISECONDS,
                100 // capacity
        );

        // Key by accountId and compute averages
        DataStream<AverageBalanceSnapshot> snapshots = enriched
                .keyBy(twb -> twb.tx.accountId)
                .process(new AverageBalanceProcessFunction());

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
                JdbcExecutionOptions.builder().withBatchSize(500).withBatchIntervalMs(200).withMaxRetries(3).build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:postgresql://postgres:5432/core")
                        .withDriverName("org.postgresql.Driver")
                        .withUsername("flink")
                        .withPassword("flink")
                        .build()
        )).name("postgres-upsert-sink");

        // Sink 2: publish JSON to Kafka avg-balances topic for Kafka Connect -> StarRocks
        SerializationSchema<AverageBalanceSnapshot> ser = (AverageBalanceSnapshot s) -> mapper.writeValueAsBytes(new HashMap<String, Object>() {{
            put("account_id", s.accountId);
            put("period_type", s.periodType);
            put("period_key", s.periodKey);
            put("avg_balance", s.averageBalance);
            put("window_start", s.windowStart);
            put("window_end", s.windowEnd);
        }});

        KafkaSerializationSchema<AverageBalanceSnapshot> kafkaSer = (element, ts) -> {
            String key = element.accountId + "|" + element.periodType + "|" + element.periodKey;
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            byte[] valBytes = ser.serialize(element);
            return new ProducerRecord<>("avg-balances", keyBytes, valBytes);
        };

        FlinkKafkaProducer<AverageBalanceSnapshot> producer = new FlinkKafkaProducer<>(
                "avg-balances",
                kafkaSer,
                kafkaProps,
                Semantic.AT_LEAST_ONCE
        );

        snapshots.addSink(producer).name("kafka-avg-producer");

        env.execute("Average Balance Multi-Granularity Job (async lookup + RocksDB TTL)");
    }
}
