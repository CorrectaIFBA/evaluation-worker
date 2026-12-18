package io.correcta.evaluation.worker.runner

import io.correcta.evaluation.worker.support.FixedDiscovery
import io.correcta.evaluation.worker.support.clock
import io.correcta.evaluation.worker.support.runnerProperties
import io.correcta.evaluation.worker.support.target
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RunnerSelectorTests {

    private val discovery = FixedDiscovery(listOf(target("a", slots = 2), target("b", slots = 2)))
    private val selector = RunnerSelector(discovery, runnerProperties(), clock)

    @Test
    fun `least loaded runner comes first`() {
        val a = target("a", slots = 2)

        assertTrue(selector.tryAcquire(a))

        assertEquals(listOf("b", "a"), selector.candidates().map { it.name })
    }

    @Test
    fun `tryAcquire stops at the runner's slots and release frees one`() {
        val a = target("a", slots = 2)

        assertTrue(selector.tryAcquire(a))
        assertTrue(selector.tryAcquire(a))
        assertFalse(selector.tryAcquire(a))

        selector.release(a)

        assertTrue(selector.tryAcquire(a))
    }

    @Test
    fun `an unavailable runner is left out during the cooldown`() {
        selector.markUnavailable(target("a"))

        assertEquals(listOf("b"), selector.candidates().map { it.name })
    }
}
