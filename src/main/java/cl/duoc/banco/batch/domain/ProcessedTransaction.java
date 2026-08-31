package cl.duoc.banco.batch.domain;

import java.math.BigDecimal;
import java.time.LocalDate;

public record ProcessedTransaction(long id, LocalDate date, BigDecimal amount, String type,
                                   boolean anomaly, String anomalyReason, int sourceLine) { }
