package io.correcta.evaluation.worker.runner.discovery

import io.correcta.evaluation.worker.runner.RunnerTarget

/*
 * Finds the evaluation-testcase-runner instances the worker can send executions to.
 * One implementation per worker.runner.mode (see RunnerMode).
 *
 * runners() is called on every dispatch, so it must return a cached snapshot and
 * never call a remote API itself: implementations refresh the snapshot in the background.
 */
interface RunnerDiscovery {

    /* Runners that look ready now. May be empty: the dispatch then waits in the retry queue. */
    fun runners(): List<RunnerTarget>
}
