package io.correcta.evaluation.worker.messaging.dispatch.models

data class DispatchTestcase(
    val id: String,
    val questionId: String,
    val position: Int,
    val input: String?,
    val expectedOutput: String?,
    val timeLimitSeconds: Int,
    val memoryLimitMB: Int,
    val type: TestcaseType,
    val createdAt: String,
    val updatedAt: String,
)
