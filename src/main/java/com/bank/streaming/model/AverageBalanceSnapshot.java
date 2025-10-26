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
