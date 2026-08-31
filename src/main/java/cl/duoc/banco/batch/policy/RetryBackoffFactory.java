package cl.duoc.banco.batch.policy;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;

public final class RetryBackoffFactory {

    private RetryBackoffFactory() { }

    public static ExponentialBackOffPolicy from(BatchApplicationProperties properties) {
        ExponentialBackOffPolicy policy = new ExponentialBackOffPolicy();
        policy.setInitialInterval(properties.getTuning().getRetryInitialIntervalMs());
        policy.setMaxInterval(properties.getTuning().getRetryMaxIntervalMs());
        policy.setMultiplier(properties.getTuning().getRetryMultiplier());
        return policy;
    }
}
