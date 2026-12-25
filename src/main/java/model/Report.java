package model;

import java.math.BigDecimal;
import java.util.Objects;

public record Report(long count, long degradedCount, BigDecimal totalFee, BigDecimal maxRate){
    public static final Report EMPTY = new Report(0, 0, BigDecimal.ZERO, BigDecimal.ZERO);

    public Report {
        Objects.requireNonNull(totalFee, "Комиссия не может быть null");
        Objects.requireNonNull(maxRate, "Максимальный курс не может быть null");
    }

    public Report merge(Report other) {
        Objects.requireNonNull(other, "Отчёт не может быть null");
        return new Report(
                this.count + other.count,
                this.degradedCount + other.degradedCount,
                this.totalFee.add(other.totalFee),
                this.maxRate.max(other.maxRate)
        );
    }
}
