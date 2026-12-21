package model;

import java.time.Instant;

public record TransactionReceipt(long txId, long fromId, long toId, long amount, Instant timestamp){}
