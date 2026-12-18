package io.correcta.evaluation.worker.runner.mock

import io.correcta.evaluation.worker.runner.mock.MockRunnerProperties.Outcome
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.runner.RunnerSelector
import io.correcta.evaluation.worker.service.DispatchOutcome
import io.correcta.evaluation.worker.service.EvaluationDispatchService
import io.correcta.evaluation.worker.support.RecordingEventPublisher
import io.correcta.evaluation.worker.support.clock
import io.correcta.evaluation.worker.support.pacedPublisher
import io.correcta.evaluation.worker.support.request
import io.correcta.evaluation.worker.support.runnerProperties
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/* The fake runner through the real dispatch service. */
class MockRunnerClientTests {

    private val published = RecordingEventPublisher()

    private fun run(outcome: Outcome): DispatchOutcome {
        val properties = MockRunnerProperties(outcome = outcome, eventDelay = Duration.ZERO)
        val service = EvaluationDispatchService(
            RunnerSelector(MockRunnerDiscovery(properties), runnerProperties(), clock),
            MockRunnerClient(properties, clock, request().testCases.associate { it.id to it.expectedOutput }),
            pacedPublisher(published),
            runnerProperties(),
            clock,
        )

        return service.dispatch(request(), attempt = 1)
    }

    @Test
    fun `PASS prints the expected outputs, so every test case matches`() {
        assertEquals(DispatchOutcome.Done, run(Outcome.PASS))

        val results = published.events.filterIsInstance<EvaluationEvent.TestCaseCompleted>()
        assertEquals(2, results.size)
        assertTrue(results.all { it.result.outputMatched == true })
        assertIs<EvaluationEvent.ExecutionCompleted>(published.events.last())
    }

    @Test
    fun `FAIL prints something else`() {
        run(Outcome.FAIL)

        assertTrue(published.events.filterIsInstance<EvaluationEvent.TestCaseCompleted>().all { it.result.outputMatched == false })
    }

    @Test
    fun `COMPILE_ERROR runs no test case`() {
        run(Outcome.COMPILE_ERROR)

        val compilation = published.events.filterIsInstance<EvaluationEvent.CompilationCompleted>().single()
        assertEquals(false, compilation.success)
        assertTrue(published.events.none { it is EvaluationEvent.TestCaseStarted })
        assertIs<EvaluationEvent.ExecutionCompleted>(published.events.last())
    }

    @Test
    fun `RUNNER_ERROR ends with EXECUTION_FAILED`() {
        run(Outcome.RUNNER_ERROR)

        assertIs<EvaluationEvent.ExecutionFailed>(published.events.last())
    }
}
