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
        System.out.println("AsyncBalanceLookupFunction initialized with JDBC URL: " + jdbcUrl);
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
        System.out.println("Async DB lookup for accountId: " + input.accountId);
        CompletableFuture.supplyAsync(() -> {
            Double balance = null;
            try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                 PreparedStatement ps = conn.prepareStatement("SELECT current_balance FROM account_balance WHERE account_id = ?")) {
                ps.setString(1, input.accountId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) balance = rs.getDouble(1);
                }
                System.out.println("Lookup result for accountId " + input.accountId + ": " + balance);
            } catch (SQLException e) {
                // log and return null; we prefer processing with zero if DB errors
                System.err.println("Async DB lookup failed: " + e.getMessage());
                e.printStackTrace();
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
