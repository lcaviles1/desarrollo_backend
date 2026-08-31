package cl.duoc.banco.batch.policy;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.stereotype.Component;

@Component
public class TransientFailureSimulator {

    private static final Logger LOGGER = LoggerFactory.getLogger(TransientFailureSimulator.class);
    private final boolean enabled;
    private final Set<String> failedJobs = ConcurrentHashMap.newKeySet();

    public TransientFailureSimulator(BatchApplicationProperties properties) {
        this.enabled = properties.getDemo().isInjectTransientFailure();
    }

    public void failFirstAttempt(String jobName) {
        if (enabled && failedJobs.add(jobName)) {
            LOGGER.warn("FALLO_TRANSITORIO_SIMULADO job={} accion=reintentar", jobName);
            throw new TransientDataAccessResourceException(
                    "Fallo transitorio controlado para demostrar la politica de reintento de " + jobName);
        }
    }
}
