package com.bank.streaming.sync;

import com.bank.streaming.model.Transaction;
import com.bank.streaming.model.TransactionWithBalance;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

/**
 * Synchronous JDBC lookup for current balance per account.
 * Intended for local/dev use; blocking per-record DB calls may limit throughput.
 */
public class SyncBalanceLookupFunction extends RichMapFunction<Transaction, TransactionWithBalance> {
    private final String jdbcUrl;
    private final String username;
    private final String password;

    private transient Connection conn;
    private transient PreparedStatement ps;

    public SyncBalanceLookupFunction(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("Postgres JDBC driver not found", e);
        }
        conn = DriverManager.getConnection(jdbcUrl, username, password);
        // keep a prepared statement to reuse per subtask
        ps = conn.prepareStatement("SELECT current_balance FROM account_balance WHERE account_id = ?");
    }

    @Override
    public TransactionWithBalance map(Transaction value) throws Exception {
        Double balance = null;
        try {
            ps.setString(1, value.accountId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    balance = rs.getDouble(1);
                }
            }
        } catch (Exception e) {
            // log to stderr; return null balance to allow processing to continue
            System.err.println("Sync DB lookup failed for accountId=" + value.accountId + ": " + e.getMessage());
            e.printStackTrace();
            balance = null;
        }
        return new TransactionWithBalance(value, balance);
    }

    @Override
    public void close() throws Exception {
        if (ps != null) {
            try { ps.close(); } catch (Exception ignored) {}
        }
        if (conn != null) {
            try { conn.close(); } catch (Exception ignored) {}
        }
        super.close();
    }
}
