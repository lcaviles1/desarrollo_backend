package cl.duoc.banco.batch.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import cl.duoc.banco.batch.domain.AnnualMovementInput;
import cl.duoc.banco.batch.domain.InterestInput;
import cl.duoc.banco.batch.domain.TransactionInput;
import cl.duoc.banco.batch.exception.DataValidationException;
import cl.duoc.banco.batch.policy.TransientFailureSimulator;
import cl.duoc.banco.batch.util.FlexibleDateParser;
import java.math.BigDecimal;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class ProcessorValidationTest {

    private final TransientFailureSimulator simulator =
            new TransientFailureSimulator(new BatchApplicationProperties());

    @Test
    void normalizaFechaLegacyYDetectaMontoAlto() throws Exception {
        var output = new TransactionProcessor(simulator)
                .process(new TransactionInput("7", "31/12/2024", "3000", " CREDITO ", 2));

        assertThat(output.date()).isEqualTo(LocalDate.of(2024, 12, 31));
        assertThat(output.type()).isEqualTo("credito");
        assertThat(output.anomaly()).isTrue();
        assertThat(output.anomalyReason()).isEqualTo("MONTO_ALTO");
    }

    @Test
    void rechazaTipoTransaccionInvalido() {
        assertThatThrownBy(() -> new TransactionProcessor(simulator)
                .process(new TransactionInput("1", "2024-01-01", "100", "invalid", 2)))
                .isInstanceOf(DataValidationException.class)
                .hasMessageContaining("Tipo de transaccion invalido");
    }

    @Test
    void calculaInteresMensualConRedondeo() throws Exception {
        var result = new InterestProcessor(simulator)
                .process(new InterestInput("101", "Ana Perez", "10000", "35", "ahorro", 2));

        assertThat(result.monthlyRate()).isEqualByComparingTo(new BigDecimal("0.0050"));
        assertThat(result.interestAmount()).isEqualByComparingTo("50.00");
        assertThat(result.finalBalance()).isEqualByComparingTo("10050.00");
    }

    @Test
    void normalizaDescripcionAnualFaltante() throws Exception {
        var result = new AnnualMovementProcessor(simulator)
                .process(new AnnualMovementInput("101", "24-03-2024", "deposito", "1000", ""));

        assertThat(result.description()).isEqualTo("SIN DESCRIPCION (NORMALIZADA)");
        assertThat(result.sourceKey()).hasSize(64);
    }

    @Test
    void rechazaFechasImposibles() {
        assertThatThrownBy(() -> FlexibleDateParser.parse("2024-13-01"))
                .isInstanceOf(DataValidationException.class);
    }
}
