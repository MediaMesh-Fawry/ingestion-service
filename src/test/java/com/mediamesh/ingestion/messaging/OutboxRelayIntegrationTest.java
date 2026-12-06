package com.mediamesh.ingestion.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.EventPublisher.MediaUploadedEvent;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventEntity;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventRepository;
import com.mediamesh.ingestion.messaging.persistence.OutboxStatus;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
@TestPropertySource(properties = {
        "storage.outbox.enabled=false",
        "storage.outbox.base-backoff=10ms",
        "storage.outbox.max-backoff=50ms"
})
class OutboxRelayIntegrationTest {

    private static final String TEST_UPLOADED_QUEUE = "test.media.uploaded.queue";

    @Autowired
    private OutboxEventPublisher outboxEventPublisher;

    @Autowired
    private OutboxRelayWorker outboxRelayWorker;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private RabbitMQContainer rabbitMqContainer;

    @BeforeEach
    void setUpQueue() {
        outboxEventRepository.deleteAll();
        Queue queue = QueueBuilder.durable(TEST_UPLOADED_QUEUE).build();
        amqpAdmin.declareQueue(queue);
        amqpAdmin.declareBinding(BindingBuilder.bind(queue)
                .to(new TopicExchange(RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE))
                .with(RabbitTopologyConfig.MEDIA_UPLOADED_ROUTING_KEY));
        amqpAdmin.purgeQueue(TEST_UPLOADED_QUEUE, false);
    }

    @AfterEach
    void tearDownQueue() {
        outboxEventRepository.deleteAll();
        amqpAdmin.deleteQueue(TEST_UPLOADED_QUEUE);
    }

    @Test
    void rolledBackTransactionLeavesNoOutboxRow() {
        UUID mediaId = UUID.randomUUID();

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            outboxEventPublisher.mediaUploaded(sampleEvent(mediaId, "rollback.mp4"));
            throw new IllegalStateException("simulated business failure");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(outboxEventRepository.findAll()).isEmpty();
    }

    @Test
    void relayPublishesInCreationOrderAsPlainJsonWithoutTypeHeaders() throws Exception {
        UUID firstMediaId = UUID.randomUUID();
        UUID secondMediaId = UUID.randomUUID();

        transactionTemplate.executeWithoutResult(
                status -> outboxEventPublisher.mediaUploaded(sampleEvent(firstMediaId, "first.mp4")));
        Thread.sleep(15);
        transactionTemplate.executeWithoutResult(
                status -> outboxEventPublisher.mediaUploaded(sampleEvent(secondMediaId, "second.mp4")));

        int published = outboxRelayWorker.relayPendingBatch();
        assertThat(published).isEqualTo(2);

        List<OutboxEventEntity> stored = outboxEventRepository.findAll();
        assertThat(stored).hasSize(2).allSatisfy(e -> {
            assertThat(e.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
            assertThat(e.getPublishedAt()).isNotNull();
        });

        Message firstMsg = rabbitTemplate.receive(TEST_UPLOADED_QUEUE, 3000);
        Message secondMsg = rabbitTemplate.receive(TEST_UPLOADED_QUEUE, 3000);
        assertThat(firstMsg).isNotNull();
        assertThat(secondMsg).isNotNull();

        assertThat(firstMsg.getMessageProperties().getHeaders()).doesNotContainKey("__TypeId__");
        assertThat(secondMsg.getMessageProperties().getHeaders()).doesNotContainKey("__TypeId__");

        JsonNode firstJson = objectMapper.readTree(new String(firstMsg.getBody(), StandardCharsets.UTF_8));
        JsonNode secondJson = objectMapper.readTree(new String(secondMsg.getBody(), StandardCharsets.UTF_8));

        assertThat(firstJson.get("eventType").asString()).isEqualTo("MEDIA_UPLOADED");
        assertThat(firstJson.get("producer").asString()).isEqualTo("ingestion-service");
        assertThat(firstJson.get("payload").get("mediaId").asString()).isEqualTo(firstMediaId.toString());
        assertThat(firstJson.get("payload").get("originalFileName").asString()).isEqualTo("first.mp4");
        assertThat(firstJson.get("payload").get("etag").asString()).isEqualTo("etag-first.mp4");
        assertThat(firstJson.get("payload").has("visibility")).isFalse();

        assertThat(secondJson.get("payload").get("mediaId").asString()).isEqualTo(secondMediaId.toString());
        assertThat(secondJson.get("payload").get("originalFileName").asString()).isEqualTo("second.mp4");
    }

    @Test
    void brokerOutageDefersBatchWithoutBurningAttemptsAndDeliversAfterRecovery() {
        UUID mediaId = UUID.randomUUID();
        transactionTemplate.executeWithoutResult(
                status -> outboxEventPublisher.mediaUploaded(sampleEvent(mediaId, "outage.mp4")));

        String containerId = rabbitMqContainer.getContainerId();
        rabbitMqContainer.getDockerClient().pauseContainerCmd(containerId).exec();
        try {
            int publishedWhileDown = outboxRelayWorker.relayPendingBatch();
            assertThat(publishedWhileDown).isZero();

            OutboxEventEntity waiting = outboxEventRepository.findAll().getFirst();
            assertThat(waiting.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(waiting.getPublishedAt()).isNull();
            assertThat(waiting.getAttempts()).isZero();
        } finally {
            rabbitMqContainer.getDockerClient().unpauseContainerCmd(containerId).exec();
        }

        int publishedAfterRecovery = outboxRelayWorker.relayPendingBatch();
        assertThat(publishedAfterRecovery).isEqualTo(1);

        Message msg = rabbitTemplate.receive(TEST_UPLOADED_QUEUE, 3000);
        assertThat(msg).isNotNull();
    }

    @Test
    void poisonEventStopsAfterTenAttemptsWithoutBlockingSubsequentEvents() throws Exception {
        UUID poisonId = UUID.randomUUID();
        UUID validMediaId = UUID.randomUUID();

        outboxEventRepository.save(OutboxEventEntity.builder()
                .eventId(poisonId)
                .exchangeName("non.existent.exchange")
                .routingKey("poison.key")
                .eventType("POISON_EVENT")
                .schemaVersion(1)
                .aggregateId(UUID.randomUUID())
                .correlationId(UUID.randomUUID().toString())
                .payload(objectMapper.createObjectNode().put("bad", true))
                .nextRetryAt(Instant.now().minusSeconds(1))
                .build());

        transactionTemplate.executeWithoutResult(
                status -> outboxEventPublisher.mediaUploaded(sampleEvent(validMediaId, "healthy.mp4")));

        for (int i = 0; i < 12; i++) {
            outboxRelayWorker.relayPendingBatch();
            Thread.sleep(60);
        }

        OutboxEventEntity poison = outboxEventRepository.findById(poisonId).orElseThrow();
        assertThat(poison.getStatus()).isEqualTo(OutboxStatus.DEAD);
        assertThat(poison.getPublishedAt()).isNull();
        assertThat(poison.getAttempts()).isEqualTo(10);
        assertThat(poison.getLastError()).isNotBlank();

        Message healthyMsg = rabbitTemplate.receive(TEST_UPLOADED_QUEUE, 3000);
        assertThat(healthyMsg).isNotNull();
        JsonNode healthyJson = objectMapper.readTree(new String(healthyMsg.getBody(), StandardCharsets.UTF_8));
        assertThat(healthyJson.get("payload").get("mediaId").asString()).isEqualTo(validMediaId.toString());
    }

    @Test
    void concurrentRelayWorkersDoNotPublishSameEventTwice() throws Exception {
        int count = 5;
        for (int i = 0; i < count; i++) {
            int idx = i;
            transactionTemplate.executeWithoutResult(status -> outboxEventPublisher
                    .mediaUploaded(sampleEvent(UUID.randomUUID(), "concurrent-" + idx + ".mp4")));
        }

        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<Integer> workerTask = () -> {
                startGate.await();
                return outboxRelayWorker.relayPendingBatch();
            };
            Future<Integer> f1 = pool.submit(workerTask);
            Future<Integer> f2 = pool.submit(workerTask);
            startGate.countDown();

            assertThat(f1.get() + f2.get()).isEqualTo(count);
        } finally {
            pool.shutdownNow();
        }

        List<Message> received = new ArrayList<>();
        Message msg;
        while ((msg = rabbitTemplate.receive(TEST_UPLOADED_QUEUE, 1000)) != null) {
            received.add(msg);
        }
        assertThat(received).hasSize(count);
    }

    private static MediaUploadedEvent sampleEvent(UUID mediaId, String originalFileName) {
        UUID groupId = UUID.randomUUID();
        return new MediaUploadedEvent(
                mediaId,
                groupId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Sample Title",
                originalFileName,
                "video/mp4",
                1024L,
                "mediamesh-raw",
                "raw/" + groupId + "/" + mediaId,
                "etag-" + originalFileName,
                UUID.randomUUID().toString());
    }
}
