package cl.duoc.banco.batch.util;

import cl.duoc.banco.batch.exception.DataValidationException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.List;

public final class FlexibleDateParser {

    private static final List<DateTimeFormatter> FORMATS = List.of(
            DateTimeFormatter.ofPattern("uuuu-MM-dd").withResolverStyle(ResolverStyle.STRICT),
            DateTimeFormatter.ofPattern("dd-MM-uuuu").withResolverStyle(ResolverStyle.STRICT),
            DateTimeFormatter.ofPattern("dd/MM/uuuu").withResolverStyle(ResolverStyle.STRICT),
            DateTimeFormatter.ofPattern("uuuu/MM/dd").withResolverStyle(ResolverStyle.STRICT)
    );

    private FlexibleDateParser() { }

    public static LocalDate parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new DataValidationException("La fecha es obligatoria");
        }
        for (DateTimeFormatter formatter : FORMATS) {
            try {
                return LocalDate.parse(raw.trim(), formatter);
            } catch (DateTimeParseException ignored) {
                // Se prueban todos los formatos legacy autorizados.
            }
        }
        throw new DataValidationException("Formato o valor de fecha invalido: " + raw);
    }
}
