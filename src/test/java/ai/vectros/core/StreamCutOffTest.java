package ai.vectros.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.vectros.VectrosApiClient;
import ai.vectros.resources.inference.requests.ChatRequest;
import ai.vectros.types.ChatMessage;
import ai.vectros.types.ChatMessageRole;
import ai.vectros.types.ChatStreamEvent;
import ai.vectros.types.RunStreamEvent;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A stream that is cut off before its last event is an error; one that ended properly never is. */
class StreamCutOffTest {

    private static final String DELTA = "data: {\"type\":\"content_delta\",\"delta\":\"Hi\"}\n\n";
    private static final String DONE = "data: {\"type\":\"done\"}\n\n";

    /** Gives {@code text}, then fails like a lost connection, or ends normally. */
    private static Reader reader(String text, boolean lost) {
        return new Reader() {
            private boolean given;
            private boolean closed;

            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                if (closed) {
                    throw new IOException("closed");
                }
                if (!given) {
                    given = true;
                    text.getChars(0, text.length(), buffer, offset);
                    return text.length();
                }
                if (lost) {
                    throw new IOException("connection reset");
                }
                return -1;
            }

            @Override
            public void close() {
                closed = true;
            }
        };
    }

    private static <T> int count(Class<T> type, String text, boolean lost) {
        int events = 0;
        for (T ignored : Stream.fromSse(type, reader(text, lost))) {
            events++;
        }
        return events;
    }

    @ParameterizedTest
    @ValueSource(strings = {DELTA, DELTA + "data: {\"type\":\"content_del", DELTA + ": keepalive\n\n"})
    void aLostConnectionIsAnErrorAfterTheEventsThatArrived(String text) {
        Iterator<ChatStreamEvent> events =
                Stream.fromSse(ChatStreamEvent.class, reader(text, true)).iterator();
        assertTrue(events.next().isContentDelta());
        VectrosApiException error = assertThrows(VectrosApiException.class, events::hasNext);
        assertInstanceOf(IOException.class, error.getCause());
        assertFalse(events.hasNext(), "the error is reported once, then the stream is over");
    }

    @Test
    void aStreamThatIsLostBeforeItsFirstEventIsAnError() {
        assertThrows(VectrosApiException.class, () -> count(ChatStreamEvent.class, "", true));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aStreamThatGaveItsLastEventIsNeverAnError(boolean lost) {
        assertEquals(2, count(ChatStreamEvent.class, DELTA + DONE, lost));
        // the last event arrived, but not the empty line after it
        assertEquals(2, count(ChatStreamEvent.class, DELTA + DONE.trim(), lost));
        assertEquals(1, count(ChatStreamEvent.class, "data: {\"type\":\"error\",\"error\":\"x\"}\n\n", lost));
        for (String type : List.of("run.completed", "run.failed", "run.cancelled", "run.ended_in_a_new_way")) {
            String last = "data: {\"type\":\"" + type + "\",\"runId\":\"r\",\"seq\":1,\"terminal\":true}\n\n";
            assertEquals(1, count(RunStreamEvent.class, last, lost), type);
        }
    }

    @Test
    void aStreamThatEndedNormallyWithoutALastEventIsNotAnError() {
        assertEquals(1, count(ChatStreamEvent.class, DELTA, false));
    }

    @Test
    void aStreamTheCallerClosesIsNotAnError() throws IOException {
        Stream<ChatStreamEvent> stream = Stream.fromSse(ChatStreamEvent.class, reader(DELTA + DELTA, true));
        Iterator<ChatStreamEvent> events = stream.iterator();
        events.next();
        stream.close();
        assertFalse(events.hasNext());
        stream.close();
    }

    @Test
    void aStreamThatIsClosedWhileItIsReadIsNotAnError() {
        AtomicReference<Stream<ChatStreamEvent>> stream = new AtomicReference<>();
        Reader closesTheStream = new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                stream.get().close();
                throw new IOException("closed");
            }

            @Override
            public void close() {}
        };
        stream.set(Stream.fromSse(ChatStreamEvent.class, closesTheStream));
        assertFalse(stream.get().iterator().hasNext());
    }

    @Test
    void aDroppedConnectionIsAnError() throws Exception {
        try (ChatServer server = new ChatServer(After.DROP)) {
            Iterator<ChatStreamEvent> events = server.chat(60).iterator();
            assertTrue(events.next().isContentDelta());
            assertThrows(VectrosApiException.class, events::hasNext);
        }
    }

    /** The client's timeout does not apply to a stream: an answer that takes longer arrives in full. */
    @Tag("timed")
    @Test
    void anAnswerThatTakesLongerThanTheTimeoutIsNotCutOff() throws Exception {
        try (ChatServer server = new ChatServer(After.FINISH_LATE)) {
            int events = 0;
            for (ChatStreamEvent ignored : server.chat(1)) {
                events++;
            }
            assertEquals(2, events);
        }
    }

    /** What the server does after the first event. */
    private enum After {
        DROP,
        FINISH_LATE
    }

    /** Answers one chat. */
    private static final class ChatServer implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
        private final After after;

        ChatServer(After after) throws IOException {
            this.after = after;
            Thread thread = new Thread(this::serve);
            thread.setDaemon(true);
            thread.start();
        }

        private void serve() {
            try (Socket socket = server.accept()) {
                InputStream in = socket.getInputStream();
                in.read(new byte[65536]);
                OutputStream out = socket.getOutputStream();
                send(out, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n");
                send(out, Integer.toHexString(DELTA.length()) + "\r\n" + DELTA + "\r\n");
                if (after == After.FINISH_LATE) {
                    Thread.sleep(2500);
                    send(out, Integer.toHexString(DONE.length()) + "\r\n" + DONE + "\r\n0\r\n\r\n");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException e) {
                // the client hung up
            }
        }

        private static void send(OutputStream out, String text) throws IOException {
            out.write(text.getBytes(StandardCharsets.UTF_8));
            out.flush();
        }

        Iterable<ChatStreamEvent> chat(int timeoutSeconds) {
            VectrosApiClient client = VectrosApiClient.builder()
                    .url("http://127.0.0.1:" + server.getLocalPort())
                    .token("unused")
                    .timeout(timeoutSeconds)
                    .build();
            ChatMessage question =
                    ChatMessage.builder().role(ChatMessageRole.USER).content("Hi").build();
            return client.inference()
                    .chatInference(ChatRequest.builder().messages(List.of(question)).build());
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }
}
