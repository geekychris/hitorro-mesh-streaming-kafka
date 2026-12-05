/*
 * Copyright (c) 2006-2025 Chris Collins
 */
package com.hitorro.mesh.streaming.kafka;

import com.hitorro.jsontypesystem.JVS;
import com.hitorro.jsontypesystem.Type;
import com.hitorro.mesh.agent.LocalTable;
import com.hitorro.streams.kafka.KafkaSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Iterator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Behavioural tests of the adapter. A real {@link KafkaSource} is built against an
 * unreachable broker (the consumer connects lazily) and is never polled, so no
 * network or broker is needed. Full end-to-end tests belong to a Testcontainers suite.
 */
class KafkaStreamingLocalTableTest {

    private static KafkaSource source() {
        return KafkaSource.builder()
                .bootstrapServers("127.0.0.1:1")
                .groupId("test-group")
                .topic("test-topic")
                .pollTimeout(Duration.ofMillis(10))
                .build();
    }

    @Test
    void exposesNameTypeAndPartitionKey() {
        Type type = new Type();
        try (KafkaStreamingLocalTable t = new KafkaStreamingLocalTable("events", type, "shard-3", source())) {
            assertThat(t.name()).isEqualTo("events");
            assertThat(t.type()).isSameAs(type);
            assertThat(t.partitionKey()).isEqualTo("shard-3");
        }
    }

    @Test
    void partitionKeyMayBeNull() {
        try (KafkaStreamingLocalTable t = new KafkaStreamingLocalTable("events", new Type(), null, source())) {
            assertThat(t.partitionKey()).isNull();
        }
    }

    @Test
    void isLocalTableAndAutoCloseable() {
        assertThat(LocalTable.class).isAssignableFrom(KafkaStreamingLocalTable.class);
        assertThat(AutoCloseable.class).isAssignableFrom(KafkaStreamingLocalTable.class);
    }

    @Test
    void openScanReturnsIteratorWithoutPolling() {
        try (KafkaStreamingLocalTable t = new KafkaStreamingLocalTable("events", new Type(), null, source())) {
            Iterator<JVS> it = t.openScan();
            assertThat(it).isNotNull();
        }
    }

    @Test
    void closeClosesUnderlyingSource() {
        KafkaStreamingLocalTable t = new KafkaStreamingLocalTable("events", new Type(), null, source());
        Iterator<JVS> it = t.openScan();
        t.close();
        assertThat(it.hasNext()).isFalse();
        assertThatCode(t::close).doesNotThrowAnyException();
    }
}
