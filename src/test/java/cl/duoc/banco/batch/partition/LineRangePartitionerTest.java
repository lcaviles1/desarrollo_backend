package cl.duoc.banco.batch.partition;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;

class LineRangePartitionerTest {

    @Test
    void reparteLineasSinSolapamientos() {
        var resource = new ByteArrayResource("header\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n"
                .getBytes(StandardCharsets.UTF_8));
        var partitions = new LineRangePartitioner(resource).partition(4);

        assertThat(partitions).hasSize(4);
        assertThat(partitions.values()).extracting(context -> context.getLong("itemCount"))
                .containsExactly(3L, 3L, 3L, 1L);
        assertThat(partitions.values()).extracting(context -> context.getLong("startIndex"))
                .containsExactly(0L, 3L, 6L, 9L);
    }
}
