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
