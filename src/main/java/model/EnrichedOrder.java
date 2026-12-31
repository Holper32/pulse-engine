package model;

import java.math.BigDecimal;

public record EnrichedOrder(
        String id,
        String tier,
        BigDecimal fee,
        BigDecimal rate,
        boolean degraded
) {
}
