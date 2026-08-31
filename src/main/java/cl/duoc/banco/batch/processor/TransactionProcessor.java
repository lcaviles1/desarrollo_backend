package cl.duoc.banco.batch.processor;

import cl.duoc.banco.batch.domain.ProcessedTransaction;
import cl.duoc.banco.batch.domain.TransactionInput;
import cl.duoc.banco.batch.exception.DataValidationException;
import cl.duoc.banco.batch.policy.TransientFailureSimulator;
import cl.duoc.banco.batch.util.FlexibleDateParser;
import java.math.BigDecimal;
import java.util.Locale;
import java.util.Set;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

@Component
public class TransactionProcessor implements ItemProcessor<TransactionInput, ProcessedTransaction> {

    private static final Set<String> VALID_TYPES = Set.of("credito", "debito");
    private static final BigDecimal ANOMALY_THRESHOLD = new BigDecimal("2500.00");
    private final TransientFailureSimulator failureSimulator;

    public TransactionProcessor(TransientFailureSimulator failureSimulator) {
        this.failureSimulator = failureSimulator;
    }

    @Override
    public ProcessedTransaction process(TransactionInput input) {
        long id = positiveLong(input.id(), "id de transaccion");
        var date = FlexibleDateParser.parse(input.date());
        BigDecimal amount = positiveAmount(input.amount(), "monto de transaccion");
        String type = normalize(input.type());
        if (!VALID_TYPES.contains(type)) {
            throw new DataValidationException("Tipo de transaccion invalido: " + input.type());
        }
        failureSimulator.failFirstAttempt("dailyTransactionJob");
        boolean anomaly = amount.compareTo(ANOMALY_THRESHOLD) >= 0;
        String reason = anomaly ? "MONTO_ALTO" : null;
        return new ProcessedTransaction(id, date, amount, type, anomaly, reason, input.sourceLine());
    }

    static long positiveLong(String raw, String field) {
        try {
            long value = Long.parseLong(raw == null ? "" : raw.trim());
            if (value <= 0) throw new NumberFormatException();
            return value;
        } catch (NumberFormatException exception) {
            throw new DataValidationException(field + " invalido: " + raw);
        }
    }

    static BigDecimal positiveAmount(String raw, String field) {
        try {
            BigDecimal value = new BigDecimal(raw == null ? "" : raw.trim());
            if (value.signum() <= 0) throw new NumberFormatException();
            return value.setScale(2);
        } catch (NumberFormatException | ArithmeticException exception) {
            throw new DataValidationException(field + " invalido: " + raw);
        }
    }

    static String normalize(String raw) {
        return raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
    }
}
