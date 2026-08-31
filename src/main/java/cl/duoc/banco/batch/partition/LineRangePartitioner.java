package cl.duoc.banco.batch.partition;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.core.io.Resource;

public class LineRangePartitioner implements Partitioner {

    private final Resource resource;

    public LineRangePartitioner(Resource resource) {
        this.resource = resource;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        long dataLines = countDataLines();
        int actualPartitions = (int) Math.max(1, Math.min(gridSize, dataLines));
        long partitionSize = (long) Math.ceil((double) dataLines / actualPartitions);
        Map<String, ExecutionContext> partitions = new LinkedHashMap<>();

        for (int partition = 0; partition < actualPartitions; partition++) {
            long startIndex = partition * partitionSize;
            long itemCount = Math.min(partitionSize, dataLines - startIndex);
            if (itemCount <= 0) {
                break;
            }
            ExecutionContext context = new ExecutionContext();
            context.putLong("startIndex", startIndex);
            context.putLong("itemCount", itemCount);
            context.putInt("partitionNumber", partition);
            partitions.put("partition" + partition, context);
        }
        return partitions;
    }

    private long countDataLines() {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8))) {
            long total = reader.lines().count();
            return Math.max(0, total - 1); // descuenta encabezado CSV
        } catch (IOException exception) {
            throw new IllegalStateException("No fue posible contar las lineas de " + resource, exception);
        }
    }
}
