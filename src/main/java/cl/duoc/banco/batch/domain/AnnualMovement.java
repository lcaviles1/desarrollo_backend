package cl.duoc.banco.batch.domain;

import java.math.BigDecimal;
import java.time.LocalDate;

public record AnnualMovement(String sourceKey, long accountId, LocalDate date, String transaction,
                             BigDecimal amount, String description) { }
