package io.correcta.evaluation.worker.messaging.cancel

import kotlin.test.Test
import kotlin.test.assertFalse

class CancelMessagingConfigTests {

    @Test
    fun `cancel queue does not use the deprecated master locator`() {
        val queue = CancelMessagingConfig().cancelQueue()

        assertFalse("x-queue-master-locator" in queue.arguments)
    }
}
