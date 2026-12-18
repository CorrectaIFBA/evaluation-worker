package io.correcta.evaluation.worker.service

import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.runner.RunnerSelector
import io.correcta.evaluation.worker.support.FixedDiscovery
import io.correcta.evaluation.worker.support.RecordingEventPublisher
import io.correcta.evaluation.worker.support.Runner
import io.correcta.evaluation.worker.support.ScriptedRunnerClient
import io.correcta.evaluation.worker.support.clock
import io.correcta.evaluation.worker.support.pacedPublisher
import io.correcta.evaluation.worker.support.request
import io.correcta.evaluation.worker.support.runnerProperties
import io.correcta.evaluation.worker.support.target
import io.grpc.Status
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class EvaluationDispatchServiceTests {

    private val published = RecordingEventPublisher()
    private val client = ScriptedRunnerClient()
    private val discovery = FixedDiscovery(listOf(target("a")))
    private val selector = RunnerSelector(discovery, runnerProperties(), clock)
    private val service = EvaluationDispatchService(selector, client, pacedPublisher(published), runnerProperties(), clock)

    @Test
    fun `a completed run is Done after its events are published in order`() {
        client.scripts["a"] = Runner::completes

        val outcome = service.dispatch(request(), attempt = 1)

        assertEquals(DispatchOutcome.Done, outcome)
        assertEquals(listOf(1L, 2L, 3L, 4L), published.events.map { it.sequenceNumber })
        assertIs<EvaluationEvent.ExecutionCompleted>(published.events.last())
        assertEquals(listOf("a" to "d1:1"), client.calls)
    }

    @Test
    fun `a later run publishes in its own sequence block and uses its own execution id`() {
        client.scripts["a"] = Runner::completes

        service.dispatch(request(), attempt = 3)

        assertEquals(listOf(2_000_001L, 2_000_002L, 2_000_003L, 2_000_004L), published.events.map { it.sequenceNumber })
        assertEquals(listOf("a" to "d1:3"), client.calls)
    }

    @Test
    fun `a runner at capacity is skipped for the next one`() {
        discovery.targets = listOf(target("a"), target("b"))
        // Candidates come in random order: whichever is tried first refuses, the second accepts.
        val order = mutableListOf<String>()
        client.scripts["a"] = { r, e -> order += "a"; if (order.size == 1) Runner.refuses(Status.Code.RESOURCE_EXHAUSTED)(r, e) else Runner.completes(r, e) }
        client.scripts["b"] = { r, e -> order += "b"; if (order.size == 1) Runner.refuses(Status.Code.RESOURCE_EXHAUSTED)(r, e) else Runner.completes(r, e) }

        val outcome = service.dispatch(request(), attempt = 1)

        assertEquals(DispatchOutcome.Done, outcome)
        assertEquals(2, order.size)
        assertEquals(2, order.toSet().size)
    }

    @Test
    fun `NoRunner when every runner refuses, and nothing is published`() {
        discovery.targets = listOf(target("a"), target("b"))
        client.scripts["a"] = Runner.refuses(Status.Code.RESOURCE_EXHAUSTED)
        client.scripts["b"] = Runner.refuses(Status.Code.UNAVAILABLE)

        assertEquals(DispatchOutcome.NoRunner, service.dispatch(request(), attempt = 1))
        assertTrue(published.events.isEmpty())
    }

    @Test
    fun `NoRunner when discovery finds nothing`() {
        discovery.targets = emptyList()

        assertEquals(DispatchOutcome.NoRunner, service.dispatch(request(), attempt = 1))
    }

    @Test
    fun `an UNAVAILABLE runner is left out of the next dispatches`() {
        client.scripts["a"] = Runner.refuses(Status.Code.UNAVAILABLE)

        service.dispatch(request(), attempt = 1)
        service.dispatch(request("d2"), attempt = 1)

        assertEquals(1, client.calls.size)
    }

    @Test
    fun `a stream lost after events is Lost with the last published number`() {
        client.scripts["a"] = Runner.breaksAfter(2, Status.Code.UNAVAILABLE)

        val outcome = service.dispatch(request(), attempt = 2)

        assertIs<DispatchOutcome.Lost>(outcome)
        assertEquals(1_000_002L, outcome.lastSequenceNumber)
        assertTrue(published.events.none { it is EvaluationEvent.ExecutionFailed })
    }

    @Test
    fun `a runner error ends the dispatch with EXECUTION_FAILED after the last event`() {
        client.scripts["a"] = Runner.breaksAfter(2, Status.Code.INTERNAL)

        val outcome = service.dispatch(request(), attempt = 1)

        assertEquals(DispatchOutcome.Done, outcome)
        val failed = assertIs<EvaluationEvent.ExecutionFailed>(published.events.last())
        assertEquals(3L, failed.sequenceNumber)
    }

    @Test
    fun `a stream that ends without a terminal event ends with EXECUTION_FAILED`() {
        client.scripts["a"] = Runner::endsWithoutResult

        assertEquals(DispatchOutcome.Done, service.dispatch(request(), attempt = 1))
        assertIs<EvaluationEvent.ExecutionFailed>(published.events.last())
    }

    @Test
    fun `ALREADY_EXISTS means another copy runs it, so this copy is dropped`() {
        client.scripts["a"] = Runner.refuses(Status.Code.ALREADY_EXISTS)

        assertEquals(DispatchOutcome.Done, service.dispatch(request(), attempt = 1))
        assertTrue(published.events.isEmpty())
    }

    @Test
    fun `a cancel that arrives first skips the run`() {
        service.cancel("d1")

        assertEquals(DispatchOutcome.Done, service.dispatch(request(), attempt = 2))
        assertTrue(client.calls.isEmpty())
        val cancelled = assertIs<EvaluationEvent.ExecutionCancelled>(published.events.single())
        assertEquals(1_000_001L, cancelled.sequenceNumber)
    }

    @Test
    fun `a cancel during the run reaches the runner with the run's execution id`() {
        client.scripts["a"] = { r, e ->
            service.cancel("d1")
            Runner.completes(r, e)
        }

        service.dispatch(request(), attempt = 2)

        assertEquals(listOf("a" to "d1:2"), client.cancels)
    }

    @Test
    fun `fail publishes EXECUTION_FAILED with the given number`() {
        service.fail(request(), 42, "gave up")

        val failed = assertIs<EvaluationEvent.ExecutionFailed>(published.events.single())
        assertEquals(42L, failed.sequenceNumber)
        assertEquals("gave up", failed.errorMessage)
    }
}
