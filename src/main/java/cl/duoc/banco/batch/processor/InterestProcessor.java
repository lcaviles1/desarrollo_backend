package cl.duoc.banco.batch.processor;

import cl.duoc.banco.batch.domain.InterestInput;
import cl.duoc.banco.batch.domain.InterestResult;
import cl.duoc.banco.batch.exception.DataValidationException;
import cl.duoc.banco.batch.policy.TransientFailureSimulator;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

@Component
public class InterestProcessor implements ItemProcessor<InterestInput, InterestResult> {

    private static final Map<String, BigDecimal> MONTHLY_RATES = Map.of(
            "ahorro", new BigDecimal("0.0050"),
            "prestamo", new BigDecimal("0.0150"),
            "hipoteca", new BigDecimal("0.0035")
    );
    private final TransientFailureSimulator failureSimulator;

    public InterestProcessor(TransientFailureSimulator failureSimulator) {
        this.failureSimulator = failureSimulator;
    }

    @Override
    public InterestResult process(InterestInput input) {
        long accountId = TransactionProcessor.positiveLong(input.accountId(), "cuenta_id");
        String name = input.name() == null ? "" : input.name().trim();
        if (name.isBlank() || name.equalsIgnoreCase("unknown")) {
            throw new DataValidationException("Nombre de titular vacio o desconocido");
        }
        BigDecimal balance = TransactionProcessor.positiveAmount(input.balance(), "saldo");
        int age = parseAge(input.age());
        String type = TransactionProcessor.normalize(input.type());
        BigDecimal rate = MONTHLY_RATES.get(type);
        if (rate == null) {
            throw new DataValidationException("Tipo de cuenta invalido: " + input.type());
        }
        failureSimulator.failFirstAttempt("monthlyInterestJob");
        BigDecimal interest = balance.multiply(rate).setScale(2, RoundingMode.HALF_UP);
        BigDecimal finalBalance = balance.add(interest).setScale(2, RoundingMode.HALF_UP);
        return new InterestResult(accountId, name, balance, age, type, rate, interest, finalBalance, input.sourceLine());
    }

    private int parseAge(String raw) {
        try {
            int age = Integer.parseInt(raw == null ? "" : raw.trim());
            if (age < 18 || age > 100) throw new NumberFormatException();
            return age;
        } catch (NumberFormatException exception) {
            throw new DataValidationException("Edad fuera de rango [18,100]: " + raw);
        }
    }
}
