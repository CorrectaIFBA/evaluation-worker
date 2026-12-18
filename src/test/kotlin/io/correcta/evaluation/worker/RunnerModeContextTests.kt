package io.correcta.evaluation.worker

import io.correcta.evaluation.worker.runner.GrpcRunnerClient
import io.correcta.evaluation.worker.runner.RunnerClient
import io.correcta.evaluation.worker.runner.discovery.RunnerDiscovery
import io.correcta.evaluation.worker.runner.discovery.StaticRunnerDiscovery
import io.fabric8.kubernetes.client.KubernetesClient
import kotlin.test.Test
import kotlin.test.assertIs
import kotlin.test.assertTrue
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.test.context.ActiveProfiles

/* Static mode wires its own discovery and the gRPC client, and nothing of kubernetes mode. */
@SpringBootTest
@ActiveProfiles("test")
class RunnerModeContextTests {
    @Autowired lateinit var context: ApplicationContext

    @Test
    fun `static mode uses gRPC and the fixed list`() {
        assertIs<StaticRunnerDiscovery>(context.getBean(RunnerDiscovery::class.java))
        assertIs<GrpcRunnerClient>(context.getBean(RunnerClient::class.java))
        assertTrue(context.getBeanNamesForType(KubernetesClient::class.java).isEmpty())
    }
}
