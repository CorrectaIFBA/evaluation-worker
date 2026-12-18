package io.correcta.evaluation.worker.service

/* How one delivery of a dispatch ended, for DispatchWorkerListener to decide what to do with the message. */
sealed interface DispatchOutcome {

    /* A terminal event (completed, failed or cancelled) was published and confirmed. Ack. */
    data object Done : DispatchOutcome

    /* No runner took it: none found, or all full or unreachable. Nothing was published. Wait, then try again as the same run. */
    data object NoRunner : DispatchOutcome

    /*
     * The run started but its stream was lost (runner died, connection dropped).
     * The runner aborts an execution whose client went away, so nothing keeps running.
     * lastSequenceNumber is the last number published for this dispatch.
     */
    data class Lost(val reason: String, val lastSequenceNumber: Long) : DispatchOutcome
}
