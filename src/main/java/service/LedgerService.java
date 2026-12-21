package service;

import model.Account;
import model.TransactionReceipt;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class LedgerService {
    private final AtomicLong txIdGenerator = new AtomicLong(0);
    private final LongAdder successfulTransfers = new LongAdder();
    private final LongAdder rejectedTransfers = new LongAdder();
    private final LongAdder totalTurnover = new LongAdder();

    public Optional<TransactionReceipt> transfer(Account from, Account to, long amount) {
        validate(from, to, amount);

        Account first = from.getId() < to.getId() ? from : to;
        Account second = (first == from) ? to : from;

        boolean transferred = false;

        first.lock();
        try {
            second.lock();
            try {
                if (from.getBalance() >= amount) {
                    from.credit(amount);
                    to.debit(amount);
                    transferred = true;
                }
            } finally {
                second.unlock();
            }
        } finally {
            first.unlock();
        }

        if (!transferred) {
            rejectedTransfers.increment();
            return Optional.empty();
        }

        successfulTransfers.increment();
        totalTurnover.add(amount);
        return Optional.of(new TransactionReceipt(
                txIdGenerator.incrementAndGet(),
                from.getId(),
                to.getId(),
                amount,
                Instant.now()
        ));
    }

    private void validate(Account from, Account to, long amount) {
        Objects.requireNonNull(from, "Счет отправителя не может быть null");
        Objects.requireNonNull(to, "Счет получателя не может быть null");
        if (amount <= 0) {
            throw new IllegalArgumentException("Сумма перевода должна быть больше 0");
        }
        if (from == to) {
            throw new IllegalArgumentException("Нельзя перевести деньги самому себе");
        }
        if (from.getId() == to.getId()) {
            throw new IllegalArgumentException("Счета должны иметь уникальные ID: " + from.getId());
        }
    }

    public long getSuccessfulTransfers() {
        return successfulTransfers.sum();
    }

    public long getRejectedTransfers() {
        return rejectedTransfers.sum();
    }

    public long getTotalTurnover() {
        return totalTurnover.sum();
    }
}
