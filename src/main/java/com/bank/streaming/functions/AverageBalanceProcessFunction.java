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
        System.out.println("AverageBalanceProcessFunction opened.");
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
        System.out.println("Processing transaction for accountId: " + input.tx.accountId + " at " + input.tx.txnTs);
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
        System.out.println("Updated balance for accountId: " + accountId + " is " + newBalance);
        lastTs.update(eventTs);

        // ensure day's timer registered
        ensureDailyTimer(eventTs, ctx);

        // IMMEDIATE EMIT (for testing/local): emit a snapshot right away so sinks persist data
        // The emitted snapshot uses the event's date as the period key and a small window anchored at the eventTs
        AverageBalanceSnapshot immediate = new AverageBalanceSnapshot(
                accountId,
                "DAILY",
                Instant.ofEpochMilli(eventTs).atZone(ZoneOffset.UTC).toLocalDate().toString(),
                newBalance,
                eventTs,
                eventTs
        );
        out.collect(immediate);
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
            // also register a short processing-time timer to surface results quickly during local testing
            long debugProcessingTs = ctx.timerService().currentProcessingTime() + Duration.ofSeconds(5).toMillis();
            ctx.timerService().registerProcessingTimeTimer(debugProcessingTs);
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
