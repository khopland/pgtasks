package io.github.khopland.pgtasks.feed.sqs;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.AckSource;
import io.github.khopland.pgtasks.feed.test.AckSourceTck;

import org.elasticmq.rest.sqs.SQSRestServer;
import org.elasticmq.rest.sqs.SQSRestServerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An SQS queue, on an ElasticMQ server in this JVM, passes the TCK. */
class SqsSourceTest extends AckSourceTck<Message, String> {

    private static final Duration VISIBILITY = Duration.ofSeconds(2);

    private static SQSRestServer server;
    private static SqsClient sqs;
    private final AtomicInteger next = new AtomicInteger();

    @BeforeAll
    static void startServer() {
        server = SQSRestServerBuilder.withInterface("localhost").withDynamicPort().start();
        int port = server.waitUntilStarted().localAddress().getPort();
        sqs = SqsClient.builder()
            .endpointOverride(URI.create("http://localhost:" + port))
            .region(Region.EU_NORTH_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("x", "x")))
            .httpClient(UrlConnectionHttpClient.create())
            .build();
    }

    @AfterAll
    static void stopServer() {
        if (sqs != null) {
            sqs.close();
        }
        if (server != null) {
            server.stopAndWait();
        }
    }

    @Override
    protected AckSource<Message, String> newSource() {
        String queue = sqs.createQueue(request -> request.queueName("tck-" + UUID.randomUUID())
            .attributes(Map.of(QueueAttributeName.VISIBILITY_TIMEOUT, String.valueOf(VISIBILITY.toSeconds())))).queueUrl();
        return SqsSource.builder(sqs, queue).lanes(2).waitTime(Duration.ofMillis(0)).build();
    }

    @Override
    protected List<String> send(AckSource<Message, String> source, int count) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String body = "message-" + next.getAndIncrement();
            sqs.sendMessage(request -> request.queueUrl(((SqsSource<Message>) source).queueUrl()).messageBody(body));
            ids.add(body);
        }
        return ids;
    }

    @Override
    protected String id(Message entry) {
        return entry.body();
    }

    @Override
    protected Duration redelivery() {
        return VISIBILITY;
    }

    @Test
    void messages_are_decoded_and_settings_are_checked() {
        String queue = sqs.createQueue(request -> request.queueName("decode-" + UUID.randomUUID())).queueUrl();
        sqs.sendMessage(request -> request.queueUrl(queue).messageBody("42"));
        SqsSource<Integer> numbers = SqsSource.builder(sqs, queue).decode(message -> Integer.valueOf(message.body()))
            .waitTime(Duration.ofSeconds(1)).visibilityTimeout(Duration.ofSeconds(5)).build();
        assertThat(numbers.receive("0", 10)).singleElement().satisfies(delivery -> assertThat(delivery.entry()).isEqualTo(42));
        assertThat(numbers.partitions()).containsExactly("0");
        assertThat(numbers.description()).isEqualTo("SQS queue " + queue);
        assertThatThrownBy(() -> SqsSource.builder(sqs, queue).waitTime(Duration.ofSeconds(21))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqsSource.builder(sqs, queue).lanes(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqsSource.builder(sqs, queue).visibilityTimeout(Duration.ofMillis(10))).isInstanceOf(IllegalArgumentException.class);
    }
}
