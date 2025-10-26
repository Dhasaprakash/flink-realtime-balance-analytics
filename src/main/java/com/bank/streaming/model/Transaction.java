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
