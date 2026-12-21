package com.mediamesh.ingestion.common.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.mediamesh.ingestion.features.cleanup.CleanupScheduler;
import com.mediamesh.ingestion.features.cleanup.CleanupWorker;
import com.mediamesh.ingestion.messaging.OutboxRelayScheduler;
import com.mediamesh.ingestion.messaging.OutboxRelayWorker;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class SchedulerToggleTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withBean(CleanupWorker.class, () -> mock(CleanupWorker.class))
            .withBean(OutboxRelayWorker.class, () -> mock(OutboxRelayWorker.class))
            .withUserConfiguration(CleanupScheduler.class, OutboxRelayScheduler.class);

    @Test
    void disablingCleanupLeavesOutboxSchedulerActive() {
        contextRunner
                .withPropertyValues("storage.cleanup.enabled=false", "storage.outbox.enabled=true")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(CleanupScheduler.class);
                    assertThat(context).hasSingleBean(OutboxRelayScheduler.class);
                    assertThat(context).hasSingleBean(CleanupWorker.class);
                    assertThat(context).hasSingleBean(OutboxRelayWorker.class);
                });
    }

    @Test
    void disablingOutboxLeavesCleanupSchedulerActive() {
        contextRunner
                .withPropertyValues("storage.cleanup.enabled=true", "storage.outbox.enabled=false")
                .run(context -> {
                    assertThat(context).hasSingleBean(CleanupScheduler.class);
                    assertThat(context).doesNotHaveBean(OutboxRelayScheduler.class);
                    assertThat(context).hasSingleBean(CleanupWorker.class);
                    assertThat(context).hasSingleBean(OutboxRelayWorker.class);
                });
    }

    @Test
    void disablingBothDisablesBothSchedulersWhileKeepingWorkers() {
        contextRunner
                .withPropertyValues("storage.cleanup.enabled=false", "storage.outbox.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(CleanupScheduler.class);
                    assertThat(context).doesNotHaveBean(OutboxRelayScheduler.class);
                    assertThat(context).hasSingleBean(CleanupWorker.class);
                    assertThat(context).hasSingleBean(OutboxRelayWorker.class);
                });
    }
}
