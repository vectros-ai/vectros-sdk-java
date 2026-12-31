package ai.vectros.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.vectros.AsyncVectrosApiClient;
import ai.vectros.VectrosApiClient;
import ai.vectros.resources.agents.requests.CreateRunRequest;
import ai.vectros.resources.auth.requests.CreateScopedKeyRequest;
import ai.vectros.resources.compliance.requests.ErasureRequest;
import ai.vectros.resources.migrations.requests.MigrationRequest;
import ai.vectros.resources.records.requests.BatchWriteRequest;
import ai.vectros.resources.records.requests.RecordDeleteIfRequest;
import ai.vectros.resources.records.requests.RecordIncrementRequest;
import ai.vectros.resources.records.requests.RecordSetIfRequest;
import ai.vectros.resources.scripts.requests.ScriptExecuteRequest;
import ai.vectros.types.AccessProfileSpec;
import ai.vectros.types.AgentDefinitionRequest;
import ai.vectros.types.CreateInviteRequest;
import ai.vectros.types.RunInput;
import ai.vectros.types.ScriptRefRequest;
import ai.vectros.types.ScriptRequest;
import ai.vectros.types.SelfErasureRequest;
import ai.vectros.types.SelfExportRequest;
import ai.vectros.types.VersionRestoreRequest;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * What the client repeats by itself, and for how long, against a server on the loopback address. Each call
 * carries an id in a header; the last part of the id tells the server what to answer.
 */
class RetryPolicyTest {

    private static final String ID = "X-Test-Id";

    private static final RecordIncrementRequest INCREMENT =
            RecordIncrementRequest.builder().field("n").by(1).build();
    private static final RecordSetIfRequest SET_IF =
            RecordSetIfRequest.builder().set(Map.of("n", 1)).where(Map.of()).build();
    private static final RecordDeleteIfRequest DELETE_IF =
            RecordDeleteIfRequest.builder().where(Map.of()).build();
    private static final BatchWriteRequest BATCH =
            BatchWriteRequest.builder().items(List.of()).build();
    private static final VersionRestoreRequest RESTORE =
            VersionRestoreRequest.builder().versionId("v").build();
    private static final ScriptRequest SCRIPT =
            ScriptRequest.builder().name("n").source("1").build();
    private static final ScriptExecuteRequest EXECUTE = ScriptExecuteRequest.builder()
            .scriptRef(ScriptRefRequest.builder().name("n").version("1").build())
            .build();
    private static final AgentDefinitionRequest AGENT =
            AgentDefinitionRequest.builder().model("m").build();
    private static final CreateRunRequest RUN = CreateRunRequest.builder()
            .agentId("a")
            .input(RunInput.builder().text("t").build())
            .build();
    private static final MigrationRequest MIGRATION = MigrationRequest.builder()
            .schemaId("s")
            .scriptRef(ScriptRefRequest.builder().name("n").version("1").build())
            .principalId("u")
            .build();
    private static final CreateScopedKeyRequest SCOPED_KEY = CreateScopedKeyRequest.builder()
            .keyName("k")
            .tenantId("t")
            .contextId("c")
            .userId("u")
            .build();
    private static final CreateInviteRequest INVITE = CreateInviteRequest.builder()
            .email("someone@example.com")
            .contextId("c")
            .accessProfile(AccessProfileSpec.builder().build())
            .build();
    private static final ErasureRequest ERASURE =
            ErasureRequest.builder().subjectType("user").build();
    private static final SelfErasureRequest SELF_ERASURE =
            SelfErasureRequest.builder().idToken("t").build();
    private static final SelfExportRequest SELF_EXPORT =
            SelfExportRequest.builder().idToken("t").build();

    private final Map<String, Integer> requests = new ConcurrentHashMap<>();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private HttpServer server;
    private VectrosApiClient client;
    private AsyncVectrosApiClient asyncClient;

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(threads);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            String id = exchange.getRequestHeaders().getFirst(ID);
            requests.merge(id, 1, Integer::sum);
            String what = id.substring(id.lastIndexOf('-') + 1);
            if (what.equals("drop")) {
                exchange.close();
                return;
            }
            byte[] body = "{\"id\":\"r\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            if (what.equals("wait")) {
                exchange.getResponseHeaders().add("Retry-After", "4");
            }
            int status = what.equals("ok") ? 200 : what.equals("wait") ? 503 : Integer.parseInt(what);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        client = VectrosApiClient.builder().url(url).token("unused").build();
        asyncClient = AsyncVectrosApiClient.builder().url(url).token("unused").build();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
        threads.shutdownNow();
    }

    private static RequestOptions id(String id) {
        return RequestOptions.builder().addHeader(ID, id).build();
    }

    private void get(String id, boolean async) {
        get(async, id(id));
    }

    private void get(boolean async, RequestOptions options) {
        if (async) {
            asyncClient.records().getRecord("r", options).join();
        } else {
            client.records().getRecord("r", options);
        }
    }

    /** The timeout limits the whole call: a server that asks for a longer wait gets no second request. */
    @Tag("timed")
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void theWaitBeforeARetryCountsTowardTheTimeout(boolean async) {
        get("warm-ok", async); // so that the timeout does not have to cover the start of the client
        String id = async + "-wait";
        RequestOptions twoSeconds = RequestOptions.builder()
                .addHeader(ID, id)
                .timeout(2, TimeUnit.SECONDS)
                .build();
        assertThrows(RuntimeException.class, () -> get(async, twoSeconds));
        assertEquals(1, requests.get(id));
    }

    /** A repeat could apply the change twice, or be refused because the first request already made it. */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void aCallThatMustNotBeRepeatedIsSentOnce(boolean async) {
        Map<String, Consumer<RequestOptions>> calls = async ? asyncCalls() : syncCalls();
        assertEquals(18, calls.size());
        calls.forEach((name, call) -> {
            for (String what : new String[] {"408", "429", "500", "503", "drop"}) {
                // So that the connection it loses is one that was already in use.
                get("warm-ok", async);
                String id = name + "-" + what;
                assertThrows(RuntimeException.class, () -> call.accept(id(id)));
                assertEquals(1, requests.get(id), id);
            }
        });
    }

    @Test
    void anOrdinaryCallIsRepeated() {
        assertThrows(RuntimeException.class, () -> get("sync-503", false));
        assertThrows(RuntimeException.class, () -> get("async-503", true));
        assertEquals(3, requests.get("sync-503"));
        assertEquals(3, requests.get("async-503"));
    }

    /** Shows that the lost connection above is one that OkHttp repeats by itself when nothing stops it. */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void anOrdinaryCallIsSentAgainAfterALostConnection(boolean async) {
        get("warm-ok", async);
        String id = async + "-drop";
        assertThrows(RuntimeException.class, () -> get(id, async));
        assertEquals(2, requests.get(id));
    }

    private Map<String, Consumer<RequestOptions>> syncCalls() {
        Map<String, Consumer<RequestOptions>> calls = new TreeMap<>();
        calls.put("incrementRecord", o -> client.records().incrementRecord("r", INCREMENT, o));
        calls.put("setRecordIf", o -> client.records().setRecordIf("r", SET_IF, o));
        calls.put("deleteRecordIf", o -> client.records().deleteRecordIf("r", DELETE_IF, o));
        calls.put("batchWriteRecords", o -> client.records().batchWriteRecords(BATCH, o));
        calls.put("restoreRecordVersion", o -> client.records().restoreRecordVersion("r", RESTORE, o));
        calls.put("restoreDocumentVersion", o -> client.documents().restoreDocumentVersion("r", RESTORE, o));
        calls.put("createScript", o -> client.scripts().createScript(SCRIPT, o));
        calls.put("executeScript", o -> client.scripts().executeScript(EXECUTE, o));
        calls.put("updateAgent", o -> client.agents().updateAgent("r", AGENT, o));
        calls.put("createRun", o -> client.agents().createRun(RUN, o).forEach(event -> {}));
        calls.put("startMigration", o -> client.migrations().startMigration(MIGRATION, o));
        calls.put("createScopedKey", o -> client.auth().createScopedKey(SCOPED_KEY, o));
        calls.put("createPublicAppKey", o -> client.auth().createPublicAppKey(o));
        calls.put("createInvite", o -> client.auth().createInvite(INVITE, o));
        calls.put("resendInvite", o -> client.auth().resendInvite(INVITE, o));
        calls.put("createErasureRequest", o -> client.compliance().createErasureRequest(ERASURE, o));
        calls.put("requestSelfErasure", o -> client.compliance().requestSelfErasure(SELF_ERASURE, o));
        calls.put("requestSelfExport", o -> client.compliance().requestSelfExport(SELF_EXPORT, o));
        return calls;
    }

    private Map<String, Consumer<RequestOptions>> asyncCalls() {
        Map<String, Consumer<RequestOptions>> calls = new TreeMap<>();
        calls.put("incrementRecord", o -> asyncClient.records().incrementRecord("r", INCREMENT, o).join());
        calls.put("setRecordIf", o -> asyncClient.records().setRecordIf("r", SET_IF, o).join());
        calls.put("deleteRecordIf", o -> asyncClient.records().deleteRecordIf("r", DELETE_IF, o).join());
        calls.put("batchWriteRecords", o -> asyncClient.records().batchWriteRecords(BATCH, o).join());
        calls.put("restoreRecordVersion", o -> asyncClient.records().restoreRecordVersion("r", RESTORE, o).join());
        calls.put("restoreDocumentVersion", o -> asyncClient.documents().restoreDocumentVersion("r", RESTORE, o).join());
        calls.put("createScript", o -> asyncClient.scripts().createScript(SCRIPT, o).join());
        calls.put("executeScript", o -> asyncClient.scripts().executeScript(EXECUTE, o).join());
        calls.put("updateAgent", o -> asyncClient.agents().updateAgent("r", AGENT, o).join());
        calls.put("createRun", o -> asyncClient.agents().createRun(RUN, o).join().forEach(event -> {}));
        calls.put("startMigration", o -> asyncClient.migrations().startMigration(MIGRATION, o).join());
        calls.put("createScopedKey", o -> asyncClient.auth().createScopedKey(SCOPED_KEY, o).join());
        calls.put("createPublicAppKey", o -> asyncClient.auth().createPublicAppKey(o).join());
        calls.put("createInvite", o -> asyncClient.auth().createInvite(INVITE, o).join());
        calls.put("resendInvite", o -> asyncClient.auth().resendInvite(INVITE, o).join());
        calls.put("createErasureRequest", o -> asyncClient.compliance().createErasureRequest(ERASURE, o).join());
        calls.put("requestSelfErasure", o -> asyncClient.compliance().requestSelfErasure(SELF_ERASURE, o).join());
        calls.put("requestSelfExport", o -> asyncClient.compliance().requestSelfExport(SELF_EXPORT, o).join());
        return calls;
    }
}
