package com.igot.cb.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Map;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class ProducerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void pushSendsSerializedValue() {
        new Producer(kafkaTemplate, new ObjectMapper()).push("topic", Map.of("eid", "SEARCH"));

        verify(kafkaTemplate).send("topic", "{\"eid\":\"SEARCH\"}");
    }

    @Test
    void pushSkipsValuesThatCannotBeSerialized() {
        new Producer(kafkaTemplate, new ObjectMapper()).push("topic", new Object());

        verify(kafkaTemplate, never()).send(anyString(), anyString());
    }
}
