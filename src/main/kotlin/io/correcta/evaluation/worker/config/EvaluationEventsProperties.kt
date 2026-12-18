package io.correcta.evaluation.worker.config

import java.time.Duration
import org.springframework.boot.context.properties.ConfigurationProperties

/* Publishing of evaluation events to RabbitMQ (see DispatchMessaging.EVALUATION_EVENTS_*). Connection settings live under spring.rabbitmq. */
@ConfigurationProperties("worker.events")
data class EvaluationEventsProperties(
    /* Least time between two events of one dispatch, so a student sees each step. Zero publishes at once. */
    val publishDelay: Duration = Duration.ZERO,
    /* Longest wait for the broker to confirm one event. */
    val confirmTimeout: Duration = Duration.ofSeconds(10),
)
