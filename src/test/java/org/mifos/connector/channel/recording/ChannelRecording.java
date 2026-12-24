package org.mifos.connector.channel.recording;

import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mockingDetails;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.camunda.zeebe.client.ZeebeClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.mifos.connector.common.worker.WorkerHarness;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;

/**
 * Runs the whole service with a stand-in for Zeebe and one for the HTTP services it calls. The tests record what the
 * service answers and sends. They were written against the Camel routes, so that replacing those can be shown to change
 * nothing, and must not depend on Camel to compile.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = { "server.ssl.enabled=false",
        "camel.server-port=0", "redis.idempotency.store=memory", "dfspids=greenbank,redbank,purplebank",
        "operations.url=${others.url}/api/v1", "rest.authorization.host=${others.url}", "identity.channel.clients[0].tenant=greenbank",
        "identity.channel.clients[0].clientId=channel-greenbank", "identity.channel.clients[0].clientSecret=secret",
        "identity.channel.clients[1].tenant=redbank", "identity.channel.clients[1].clientId=channel-redbank",
        "identity.channel.clients[1].clientSecret=p%ss w+rd" })
@ActiveProfiles("tenants")
public abstract class ChannelRecording {

    /** Settings that are off or empty as shipped. Every test that needs one of them shares this application. */
    @Retention(RetentionPolicy.RUNTIME)
    @TestPropertySource(properties = { "bpmn.flows.special-payer-prefix=6666", "operations.auth-enabled=true",
            "bpmns.tenants[0].id=redbank", "bpmns.tenants[0].flows.payment-transfer=own_transfer-{dfspid}",
            "bpmns.tenants[0].flows.gsma-base-transaction=own_gsma-{dfspid}" })
    protected @interface OtherSettings {}

    protected record Answer(int status, String contentType, Object body) {
    }

    /** A started workflow. A text variable that holds JSON is parsed, and its name gets " (text)" added. */
    protected record Start(String transactionId, String process, Map<String, Object> variables) {
    }

    /** Shared by all applications the tests start, so it runs the workers of the one that started last. */
    protected static final WorkerHarness ZEEBE = new WorkerHarness();
    protected static final WireMockServer OTHERS = new WireMockServer(options().dynamicPort().dynamicHttpsPort());

    private static final ObjectMapper JSON = new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final Set<String> SET_BY_ANY_CLIENT = Set.of("host", "user-agent", "accept", "accept-encoding", "connection",
            "content-length", "transfer-encoding");

    static {
        OTHERS.start();
    }

    @TestBean
    private ZeebeClient zeebeClient;

    @LocalServerPort
    private int port;

    private long testStarted;

    protected HttpHeaders lastHeaders;

    static ZeebeClient zeebeClient() {
        return ZEEBE.client();
    }

    @DynamicPropertySource
    static void others(DynamicPropertyRegistry registry) {
        registry.add("others.url", ChannelRecording::others);
        registry.add("others.https-port", OTHERS::httpsPort);
    }

    protected static String others() {
        return "http://localhost:" + OTHERS.port();
    }

    @BeforeEach
    void forgetEarlierTests() {
        OTHERS.resetAll();
        ZEEBE.clear();
        clearInvocations(ZEEBE.client());
        testStarted = System.currentTimeMillis();
    }

    /**
     * Headers are name, value, name, value. A null value leaves the header out; X-CorrelationID is a new one if not
     * named.
     */
    protected Answer get(String path, String... headers) {
        return send(HttpRequest.newBuilder().GET(), path, headers);
    }

    protected Answer post(String path, String body, String... headers) {
        return send(HttpRequest.newBuilder().POST(HttpRequest.BodyPublishers.ofString(body)).header("Content-Type", "application/json"),
                path, headers);
    }

    protected static Answer json(int status, String body) {
        return new Answer(status, "application/json", parse(body));
    }

    protected static Object parse(String json) {
        try {
            return JSON.readValue(json, Object.class);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    protected static String quoted(String text) {
        return text == null ? null : '"' + text + '"';
    }

    protected static List<String> zeebeCalls() {
        return mockingDetails(ZEEBE.client()).getInvocations().stream().map(call -> call.getMethod().getName()).toList();
    }

    protected Start onlyStart() {
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand");
        WorkerHarness.Started started = ZEEBE.started().getFirst();
        Map<String, Object> variables = variablesOf(started);
        return new Start((String) started.variables().get("transactionId"), started.bpmnProcessId(), variables);
    }

    /** All but the transaction ID and the start time, which differ each time. */
    protected Map<String, Object> variablesOf(WorkerHarness.Started started) {
        Map<String, Object> variables = new TreeMap<>();
        started.variables().forEach((name, value) -> {
            boolean json = value instanceof String text && (text.startsWith("{") || text.startsWith("[{"));
            variables.put(json ? name + " (text)" : name, json ? parse((String) value) : value);
        });
        assertThat((String) variables.remove("transactionId")).isNotBlank();
        assertThat((long) variables.remove("originDate")).isBetween(testStarted, System.currentTimeMillis());
        return variables;
    }

    /**
     * The requests the service sent, first to last, without the headers that any HTTP client sets for itself. The keys
     * of a JSON body are sorted.
     */
    protected static List<String> sent() {
        return OTHERS.getAllServeEvents().reversed().stream().map(event -> asText(event.getRequest())).toList();
    }

    private static String asText(LoggedRequest request) {
        String headers = request.getHeaders().all().stream()
                .filter(header -> !SET_BY_ANY_CLIENT.contains(header.key().toLowerCase(Locale.ROOT)))
                .map(header -> "\n" + header.key().toLowerCase(Locale.ROOT) + ": " + String.join(", ", header.values())).sorted()
                .collect(Collectors.joining());
        String body = request.getBodyAsString();
        return request.getMethod() + " " + request.getUrl() + headers + (body.isEmpty() ? "" : "\n" + sorted(body));
    }

    private static String sorted(String json) {
        try {
            return JSON.writeValueAsString(parse(json));
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Answer send(HttpRequest.Builder request, String path, String... headers) {
        request.uri(URI.create("http://localhost:" + port + path)).timeout(Duration.ofSeconds(30));
        if (!Arrays.asList(headers).contains("X-CorrelationID")) {
            request.header("X-CorrelationID", UUID.randomUUID().toString());
        }
        for (int i = 0; i < headers.length; i += 2) {
            if (headers[i + 1] != null) {
                request.header(headers[i], headers[i + 1]);
            }
        }
        try {
            HttpResponse<String> response = HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
            lastHeaders = response.headers();
            String contentType = response.headers().firstValue("Content-Type").orElse(null);
            boolean json = contentType != null && contentType.startsWith("application/json") && !response.body().isEmpty();
            return new Answer(response.statusCode(), contentType, json ? parse(response.body()) : response.body());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
