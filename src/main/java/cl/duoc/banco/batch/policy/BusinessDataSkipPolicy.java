package cl.duoc.banco.batch.policy;

import cl.duoc.banco.batch.exception.DataValidationException;
import org.springframework.batch.core.step.skip.SkipLimitExceededException;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.batch.infrastructure.item.file.FlatFileParseException;

public class BusinessDataSkipPolicy implements SkipPolicy {

    private final long skipLimit;

    public BusinessDataSkipPolicy(long skipLimit) {
        this.skipLimit = skipLimit;
    }

    @Override
    public boolean shouldSkip(Throwable throwable, long skipCount) throws SkipLimitExceededException {
        boolean recoverableBadData = throwable instanceof DataValidationException
                || throwable instanceof FlatFileParseException;
        if (!recoverableBadData) {
            return false;
        }
        if (skipCount >= skipLimit) {
            throw new SkipLimitExceededException(skipLimit, throwable);
        }
        return true;
    }
}
