package cl.duoc.banco.batch.processor;

import cl.duoc.banco.batch.domain.AnnualMovement;
import cl.duoc.banco.batch.domain.AnnualMovementInput;
import cl.duoc.banco.batch.exception.DataValidationException;
import cl.duoc.banco.batch.policy.TransientFailureSimulator;
import cl.duoc.banco.batch.util.FlexibleDateParser;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Set;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

@Component
public class AnnualMovementProcessor implements ItemProcessor<AnnualMovementInput, AnnualMovement> {

    private static final Set<String> VALID_TYPES = Set.of("deposito", "retiro", "compra");
    private final TransientFailureSimulator failureSimulator;

    public AnnualMovementProcessor(TransientFailureSimulator failureSimulator) {
        this.failureSimulator = failureSimulator;
    }

    @Override
    public AnnualMovement process(AnnualMovementInput input) {
        long accountId = TransactionProcessor.positiveLong(input.accountId(), "cuenta_id");
        var date = FlexibleDateParser.parse(input.date());
        String transaction = TransactionProcessor.normalize(input.transaction());
        if (!VALID_TYPES.contains(transaction)) {
            throw new DataValidationException("Movimiento anual invalido: " + input.transaction());
        }
        var amount = TransactionProcessor.positiveAmount(input.amount(), "monto anual");
        String description = input.description() == null || input.description().isBlank()
                ? "SIN DESCRIPCION (NORMALIZADA)" : input.description().trim();
        failureSimulator.failFirstAttempt("annualStatementJob");
        String sourceKey = sha256(accountId + "|" + date + "|" + transaction + "|" + amount + "|" + description);
        return new AnnualMovement(sourceKey, accountId, date, transaction, amount, description);
    }

    private String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 no disponible", exception);
        }
    }
}
