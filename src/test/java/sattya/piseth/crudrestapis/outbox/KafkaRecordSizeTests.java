package sattya.piseth.crudrestapis.outbox;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class KafkaRecordSizeTests {
    @Test
    void includesProtocolOverheadAndOptionalKeyAndValueBytes() {
        assertThat(KafkaRecordSize.withinLimit(null, null, 512)).isTrue();
        assertThat(KafkaRecordSize.withinLimit(new byte[]{1}, null, 513)).isTrue();
        assertThat(KafkaRecordSize.withinLimit(null, new byte[]{1}, 513)).isTrue();
        assertThat(KafkaRecordSize.withinLimit(new byte[]{1}, new byte[]{2}, 514)).isTrue();
        assertThat(KafkaRecordSize.withinLimit(new byte[]{1}, new byte[]{2}, 513)).isFalse();
    }
}