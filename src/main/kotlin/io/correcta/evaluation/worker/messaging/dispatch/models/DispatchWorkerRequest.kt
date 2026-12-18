package io.correcta.evaluation.worker.messaging.dispatch.models

data class DispatchWorkerRequest(
    val dispatcherId: String,
    val dispatchingType: EvaluationType,

    val harness: String = "",
    val sourceCode: String,
    val language: String,

    val testCases: List<DispatchTestcase>,
)
