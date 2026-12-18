package io.correcta.evaluation.worker.runner

import correcta.runner.v1.RunnerGrpc
import correcta.runner.v1.RunnerOuterClass
import correcta.runner.v1.RunnerOuterClass.CancelExecutionResponse
import correcta.runner.v1.RunnerOuterClass.ExecuteRequest
import correcta.runner.v1.RunnerOuterClass.ExecutionEvent
import correcta.runner.v1.RunnerOuterClass.ExecutionStatusResponse
import io.correcta.evaluation.worker.config.RunnerProperties
import io.grpc.Status
import io.grpc.stub.StreamObserver
import java.util.concurrent.TimeUnit
import org.springframework.stereotype.Component

@Component
class GrpcRunnerClient(
    val channelProvider: RunnerChannelProvider,
    val properties: RunnerProperties,
) : RunnerClient {

    override fun execute(target: RunnerTarget, request: ExecuteRequest, events: StreamObserver<ExecutionEvent>) {
        asyncStub(target).execute(request, EvictOnUnavailable(target, events))
    }

    override fun cancel(target: RunnerTarget, executionId: String): CancelExecutionResponse {
        return blockingStub(target)
            .cancel(RunnerOuterClass.CancelExecutionRequest.newBuilder().setExecutionId(executionId).build())
    }

    override fun getExecutionStatus(target: RunnerTarget, executionId: String): ExecutionStatusResponse {
        return blockingStub(target)
            .getExecutionStatus(RunnerOuterClass.GetExecutionRequest.newBuilder().setExecutionId(executionId).build())
    }

    /* Stubs are cheap; the channel behind them is shared. Deadlines start when the stub is made. */
    private fun asyncStub(target: RunnerTarget): RunnerGrpc.RunnerStub =
        RunnerGrpc.newStub(channelProvider.channelFor(target))
            .withDeadlineAfter(properties.executeDeadline.toMillis(), TimeUnit.MILLISECONDS)

    private fun blockingStub(target: RunnerTarget): RunnerGrpc.RunnerBlockingStub =
        RunnerGrpc.newBlockingStub(channelProvider.channelFor(target))
            .withDeadlineAfter(properties.unaryDeadline.toMillis(), TimeUnit.MILLISECONDS)

    /*
     * A runner that cannot be reached has most likely gone away (pod deleted,
     * container stopped). Its channel is dropped so it does not linger; a runner
     * that comes back at the same address gets a new one on the next call.
     */
    private inner class EvictOnUnavailable(
        private val target: RunnerTarget,
        private val delegate: StreamObserver<ExecutionEvent>,
    ) : StreamObserver<ExecutionEvent> by delegate {

        override fun onError(t: Throwable) {
            if (Status.fromThrowable(t).code == Status.Code.UNAVAILABLE) channelProvider.evict(target)

            delegate.onError(t)
        }
    }
}
