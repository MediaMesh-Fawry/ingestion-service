package com.mediamesh.ingestion.common.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitTemplateCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares RabbitMQ exchanges, queues, dead-letter topology, and a
 * type-header-free {@link RabbitTemplate}.
 */
@Slf4j
@Configuration
public class RabbitTopologyConfig {

    public static final String MEDIA_LIFECYCLE_EXCHANGE = "media.lifecycle";
    public static final String MEDIA_UPLOADED_ROUTING_KEY = "media.uploaded";
    public static final String MEDIA_LIFECYCLE_QUEUE = "ingestion.media.lifecycle.queue";
    public static final String MEDIA_DELETED_ROUTING_KEY = "media.deleted";
    public static final String TRANSCODING_COMPLETED_ROUTING_KEY = "transcoding.completed";
    public static final String MEDIA_LIFECYCLE_DLX = MEDIA_LIFECYCLE_EXCHANGE + ".dlx";
    public static final String MEDIA_LIFECYCLE_DLQ = MEDIA_LIFECYCLE_QUEUE + ".dlq";

    public static final String IDENTITY_GROUP_EXCHANGE = "identity.group.events";
    public static final String IDENTITY_GROUP_QUEUE = "ingestion.identity.group.queue";
    public static final String IDENTITY_GROUP_ROUTING_PATTERN = "identity.group.*";
    public static final String IDENTITY_GROUP_DLX = IDENTITY_GROUP_EXCHANGE + ".dlx";
    public static final String IDENTITY_GROUP_DLQ = IDENTITY_GROUP_QUEUE + ".dlq";

    public static final String LIBRARY_EVENTS_EXCHANGE = "library.events";
    public static final String LIBRARY_EVENTS_QUEUE = "ingestion.library.queue";
    public static final String LIBRARY_EVENTS_ROUTING_PATTERN = "library.*";
    public static final String LIBRARY_EVENTS_DLX = LIBRARY_EVENTS_EXCHANGE + ".dlx";
    public static final String LIBRARY_EVENTS_DLQ = LIBRARY_EVENTS_QUEUE + ".dlq";

    // --- Exchanges ---

    @Bean
    public TopicExchange mediaLifecycleExchange() {
        return ExchangeBuilder.topicExchange(MEDIA_LIFECYCLE_EXCHANGE).durable(true).build();
    }

    @Bean
    public DirectExchange mediaLifecycleDlx() {
        return ExchangeBuilder.directExchange(MEDIA_LIFECYCLE_DLX).durable(true).build();
    }

    @Bean
    public TopicExchange identityGroupExchange() {
        return ExchangeBuilder.topicExchange(IDENTITY_GROUP_EXCHANGE).durable(true).build();
    }

    @Bean
    public DirectExchange identityGroupDlx() {
        return ExchangeBuilder.directExchange(IDENTITY_GROUP_DLX).durable(true).build();
    }

    @Bean
    public TopicExchange libraryEventsExchange() {
        return ExchangeBuilder.topicExchange(LIBRARY_EVENTS_EXCHANGE).durable(true).build();
    }

    @Bean
    public DirectExchange libraryEventsDlx() {
        return ExchangeBuilder.directExchange(LIBRARY_EVENTS_DLX).durable(true).build();
    }

    // --- Queues & DLQs ---

    @Bean
    public Queue mediaLifecycleQueue() {
        return QueueBuilder.durable(MEDIA_LIFECYCLE_QUEUE)
                .deadLetterExchange(MEDIA_LIFECYCLE_DLX)
                .deadLetterRoutingKey(MEDIA_LIFECYCLE_DLQ)
                .build();
    }

    @Bean
    public Queue mediaLifecycleDlq() {
        return QueueBuilder.durable(MEDIA_LIFECYCLE_DLQ).build();
    }

    @Bean
    public Queue identityGroupQueue() {
        return QueueBuilder.durable(IDENTITY_GROUP_QUEUE)
                .deadLetterExchange(IDENTITY_GROUP_DLX)
                .deadLetterRoutingKey(IDENTITY_GROUP_DLQ)
                .build();
    }

    @Bean
    public Queue identityGroupDlq() {
        return QueueBuilder.durable(IDENTITY_GROUP_DLQ).build();
    }

    @Bean
    public Queue libraryEventsQueue() {
        return QueueBuilder.durable(LIBRARY_EVENTS_QUEUE)
                .deadLetterExchange(LIBRARY_EVENTS_DLX)
                .deadLetterRoutingKey(LIBRARY_EVENTS_DLQ)
                .build();
    }

    @Bean
    public Queue libraryEventsDlq() {
        return QueueBuilder.durable(LIBRARY_EVENTS_DLQ).build();
    }

    // --- Bindings ---

    @Bean
    public Binding mediaDeletedBinding(
            @Qualifier("mediaLifecycleQueue") Queue queue,
            @Qualifier("mediaLifecycleExchange") TopicExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(MEDIA_DELETED_ROUTING_KEY);
    }

    @Bean
    public Binding transcodingCompletedBinding(
            @Qualifier("mediaLifecycleQueue") Queue queue,
            @Qualifier("mediaLifecycleExchange") TopicExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(TRANSCODING_COMPLETED_ROUTING_KEY);
    }

    @Bean
    public Binding mediaLifecycleDlqBinding(
            @Qualifier("mediaLifecycleDlq") Queue dlq,
            @Qualifier("mediaLifecycleDlx") DirectExchange dlx) {
        return BindingBuilder.bind(dlq).to(dlx).with(MEDIA_LIFECYCLE_DLQ);
    }

    @Bean
    public Binding identityGroupBinding(
            @Qualifier("identityGroupQueue") Queue queue,
            @Qualifier("identityGroupExchange") TopicExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(IDENTITY_GROUP_ROUTING_PATTERN);
    }

    @Bean
    public Binding identityGroupDlqBinding(
            @Qualifier("identityGroupDlq") Queue dlq,
            @Qualifier("identityGroupDlx") DirectExchange dlx) {
        return BindingBuilder.bind(dlq).to(dlx).with(IDENTITY_GROUP_DLQ);
    }

    @Bean
    public Binding libraryEventsBinding(
            @Qualifier("libraryEventsQueue") Queue queue,
            @Qualifier("libraryEventsExchange") TopicExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(LIBRARY_EVENTS_ROUTING_PATTERN);
    }

    @Bean
    public Binding libraryEventsDlqBinding(
            @Qualifier("libraryEventsDlq") Queue dlq,
            @Qualifier("libraryEventsDlx") DirectExchange dlx) {
        return BindingBuilder.bind(dlq).to(dlx).with(LIBRARY_EVENTS_DLQ);
    }

    // --- RabbitTemplate Customization ---
    @Bean
    public RabbitTemplateCustomizer rabbitCallbacksCustomizer() {
        return template -> {
            template.setReturnsCallback(returned -> {
                var props = returned.getMessage().getMessageProperties();
                if (returned.getReplyCode() == 312) {
                    log.debug("Unrouted message exchange={} routingKey={} messageId={}",
                            returned.getExchange(), returned.getRoutingKey(), props.getMessageId());
                } else {
                    log.error("Returned message exchange={} routingKey={} replyCode={} replyText={} messageId={}",
                            returned.getExchange(), returned.getRoutingKey(),
                            returned.getReplyCode(), returned.getReplyText(), props.getMessageId());
                }
            });
            template.setConfirmCallback((correlation, ack, cause) -> {
                if (!ack) {
                    log.warn("Publisher nack correlationId={} cause={}",
                            correlation != null ? correlation.getId() : "unknown", cause);
                }
            });
        };
    }
}
