package ai.vectros.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.vectros.types.ChatStreamEvent;
import ai.vectros.types.DocumentAskStreamEvent;
import ai.vectros.types.RagStreamEvent;
import ai.vectros.types.RunStreamEvent;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** A stream event of a type this SDK does not know keeps its content, for every kind of stream. */
class UnknownEventTest {

    private static final String EVENT = "{\"type\":\"new_event\",\"count\":5}";
    private static final Optional<Object> CONTENT = Optional.of(Map.of("type", "new_event", "count", 5));

    private static <T> T read(String json, Class<T> type) throws Exception {
        return ObjectMappers.JSON_MAPPER.readValue(json, type);
    }

    @Test
    void anUnknownEventKeepsItsContent() throws Exception {
        assertEquals(CONTENT, read(EVENT, ChatStreamEvent.class)._getUnknown());
        assertEquals(CONTENT, read(EVENT, RagStreamEvent.class)._getUnknown());
        assertEquals(CONTENT, read(EVENT, DocumentAskStreamEvent.class)._getUnknown());
        assertEquals(CONTENT, read(EVENT, RunStreamEvent.class)._getUnknown());
    }

    @Test
    void unknownEventsCanBeCompared() throws Exception {
        ChatStreamEvent event = read(EVENT, ChatStreamEvent.class);
        assertEquals(event, read(EVENT, ChatStreamEvent.class));
        assertEquals(read(EVENT, RagStreamEvent.class), read(EVENT, RagStreamEvent.class));
        assertEquals(read(EVENT, DocumentAskStreamEvent.class), read(EVENT, DocumentAskStreamEvent.class));
        assertEquals(read(EVENT, RunStreamEvent.class), read(EVENT, RunStreamEvent.class));
        assertEquals(event.hashCode(), read(EVENT, ChatStreamEvent.class).hashCode());
        assertFalse(event.equals(read("{\"type\":\"other_event\"}", ChatStreamEvent.class)));
    }

    @Test
    void aKnownEventIsNotUnknown() throws Exception {
        ChatStreamEvent event = read("{\"type\":\"content_delta\",\"delta\":\"Hi\"}", ChatStreamEvent.class);
        assertTrue(event.isContentDelta());
        assertEquals(Optional.empty(), event._getUnknown());
    }
}
