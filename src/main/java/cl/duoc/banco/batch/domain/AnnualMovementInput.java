package cl.duoc.banco.batch.domain;

public record AnnualMovementInput(String accountId, String date, String transaction, String amount, String description) { }
