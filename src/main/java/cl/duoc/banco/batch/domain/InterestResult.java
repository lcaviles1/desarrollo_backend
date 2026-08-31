package cl.duoc.banco.batch.domain;

import java.math.BigDecimal;

public record InterestResult(long accountId, String name, BigDecimal originalBalance, int age,
                             String accountType, BigDecimal monthlyRate, BigDecimal interestAmount,
                             BigDecimal finalBalance, int sourceLine) { }
