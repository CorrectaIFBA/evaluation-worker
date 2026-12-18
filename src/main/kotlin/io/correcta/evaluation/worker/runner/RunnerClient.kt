package io.correcta.evaluation.worker.runner

import correcta.runner.v1.RunnerOuterClass.CancelExecutionResponse
import correcta.runner.v1.RunnerOuterClass.ExecuteRequest
import correcta.runner.v1.RunnerOuterClass.ExecutionEvent
import correcta.runner.v1.RunnerOuterClass.ExecutionStatusResponse
import io.grpc.stub.StreamObserver

/*
 * Client of the correcta.runner.v1.Runner service of evaluation-testcase-runner.
 * GrpcRunnerClient in production; tests use in-process fakes.
 */
interface RunnerClient {

    /* Starts an execution; events arrive on the observer until it completes or fails. */
    fun execute(target: RunnerTarget, request: ExecuteRequest, events: StreamObserver<ExecutionEvent>)

    fun cancel(target: RunnerTarget, executionId: String): CancelExecutionResponse

    fun getExecutionStatus(target: RunnerTarget, executionId: String): ExecutionStatusResponse
}
