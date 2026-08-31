package cl.duoc.banco.batch.domain;

public record TransactionInput(String id, String date, String amount, String type, int sourceLine) { }
