package cl.duoc.banco.batch.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "batch")
public class BatchApplicationProperties {

    private String job = "all";
    private long runId;
    private final Input input = new Input();
    private final Tuning tuning = new Tuning();
    private final Demo demo = new Demo();

    public String getJob() { return job; }
    public void setJob(String job) { this.job = job; }
    public long getRunId() { return runId; }
    public void setRunId(long runId) { this.runId = runId; }
    public Input getInput() { return input; }
    public Tuning getTuning() { return tuning; }
    public Demo getDemo() { return demo; }

    public static class Input {
        private String transactions;
        private String interests;
        private String annualAccounts;

        public String getTransactions() { return transactions; }
        public void setTransactions(String transactions) { this.transactions = transactions; }
        public String getInterests() { return interests; }
        public void setInterests(String interests) { this.interests = interests; }
        public String getAnnualAccounts() { return annualAccounts; }
        public void setAnnualAccounts(String annualAccounts) { this.annualAccounts = annualAccounts; }
    }

    public static class Tuning {
        private int gridSize = 4;
        private int corePoolSize = 4;
        private int maxPoolSize = 8;
        private int chunkSize = 50;
        private int skipLimit = 500;
        private int retryLimit = 3;
        private long retryInitialIntervalMs = 100;
        private long retryMaxIntervalMs = 1000;
        private double retryMultiplier = 2.0;

        public int getGridSize() { return gridSize; }
        public void setGridSize(int gridSize) { this.gridSize = gridSize; }
        public int getCorePoolSize() { return corePoolSize; }
        public void setCorePoolSize(int corePoolSize) { this.corePoolSize = corePoolSize; }
        public int getMaxPoolSize() { return maxPoolSize; }
        public void setMaxPoolSize(int maxPoolSize) { this.maxPoolSize = maxPoolSize; }
        public int getChunkSize() { return chunkSize; }
        public void setChunkSize(int chunkSize) { this.chunkSize = chunkSize; }
        public int getSkipLimit() { return skipLimit; }
        public void setSkipLimit(int skipLimit) { this.skipLimit = skipLimit; }
        public int getRetryLimit() { return retryLimit; }
        public void setRetryLimit(int retryLimit) { this.retryLimit = retryLimit; }
        public long getRetryInitialIntervalMs() { return retryInitialIntervalMs; }
        public void setRetryInitialIntervalMs(long retryInitialIntervalMs) { this.retryInitialIntervalMs = retryInitialIntervalMs; }
        public long getRetryMaxIntervalMs() { return retryMaxIntervalMs; }
        public void setRetryMaxIntervalMs(long retryMaxIntervalMs) { this.retryMaxIntervalMs = retryMaxIntervalMs; }
        public double getRetryMultiplier() { return retryMultiplier; }
        public void setRetryMultiplier(double retryMultiplier) { this.retryMultiplier = retryMultiplier; }
    }

    public static class Demo {
        private boolean injectTransientFailure;
        public boolean isInjectTransientFailure() { return injectTransientFailure; }
        public void setInjectTransientFailure(boolean injectTransientFailure) { this.injectTransientFailure = injectTransientFailure; }
    }
}
