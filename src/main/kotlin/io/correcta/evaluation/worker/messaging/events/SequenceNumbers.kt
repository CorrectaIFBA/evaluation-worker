package io.correcta.evaluation.worker.messaging.events

/*
 * Published sequence numbers across the runs of one dispatch.
 *
 * Every run starts on a runner whose own numbering starts at 1 again. core-service
 * skips any event whose number is not above the last one it applied, so the
 * events of a second run would be dropped. Each run therefore gets its own block:
 * run n publishes (n - 1) * STRIDE + the runner's number. Every event of a later
 * run is above every event of an earlier one, and core-service needs no change.
 *
 * Run 1 keeps the runner's numbers unchanged (offset 0), as before retries existed.
 * A runner sends at most 3 + 2 * RUNNER_MAX_TEST_CASES (100) + 1 events, far below STRIDE.
 */
object SequenceNumbers {
    const val STRIDE = 1_000_000L

    fun offset(attempt: Int): Long = (attempt - 1) * STRIDE

    /* Number of the first event of a run, for events the worker makes itself before any runner event. */
    fun first(attempt: Int): Long = offset(attempt) + 1
}
