# Correcta Evaluation Worker

Spring Boot (Kotlin) service between core-service (evaluation module) and evaluation-testcase-runner.

```text
core-service --RabbitMQ--> evaluation-worker --gRPC--> evaluation-testcase-runner (pods)
     ^                            |
     +---------RabbitMQ-----------+ evaluation events
```

1. Consumes `DispatchWorkerRequest` from the RabbitMQ queue `evaluation-runner.evaluation-dispatch-runner`.
2. Finds runners with the strategy of `ENV_RUNNER_MODE` (Kubernetes pods in deployment, a fixed list in development).
3. Sends an `ExecuteRequest` to one runner and reads its `ExecutionEvent` stream.
4. Publishes the events to the RabbitMQ queue `evaluation-orchestrator.evaluation-events`.
5. Acks the dispatch only after the terminal event is confirmed; a lost run is retried (see Recovery).

## Layout

```text
src/main/proto/runner.proto     Copy of evaluation-testcase-runner/proto/runner.proto (keep identical)
src/main/kotlin/io/correcta/evaluation/worker/
  config/                       Beans and @ConfigurationProperties (modes, Kubernetes, gRPC, events, retries, clock)
  messaging/dispatch/           RabbitMQ topology, DispatchWorkerListener (manual ack), DispatchRequeuer, request models
  messaging/cancel/             Cancel fanout listener
  messaging/events/             EvaluationEventPublisher (RabbitMQ), PacedEventPublisher, SequenceNumbers, event models
  runner/                       RunnerClient, GrpcRunnerClient, RunnerChannelProvider, RunnerSelector, RunnerTarget, RunnerMode
  runner/discovery/             RunnerDiscovery + Kubernetes and Static strategies
  service/                      EvaluationDispatchService (one delivery of a dispatch end to end), DispatchOutcome
```

Java classes are generated from the proto at build time (`correcta.runner.v1.RunnerGrpc`,
`correcta.runner.v1.RunnerOuterClass`). After the runner changes its proto, copy it again.

The RabbitMQ topology is the same as in core-service (`EvaluationMessaging`). Keep both
copies identical: RabbitMQ refuses a queue declared again with other arguments.

Runners are addressed one by one, not through a Service. A runner keeps execution state in memory,
so `Cancel` and `GetExecutionStatus` must reach the runner that started the execution.

## Runner modes

The worker is Kubernetes-native. `ENV_RUNNER_MODE` picks one `RunnerDiscovery` (where runners are);
the client is always gRPC:

| Mode         | Discovery                                                         |
|--------------|-------------------------------------------------------------------|
| `kubernetes` | Informer on pods labelled `app.kubernetes.io/name=<runner>`; Ready, with IP, not terminating |
| `static`     | `ENV_RUNNER_TARGETS` (`host:port@slots,...`), for development and tests without a cluster |

Default is `kubernetes`; the `local` profile defaults to `static` (`localhost:50051`).
Static mode creates no Kubernetes client, so it never reads a kubeconfig. Tests use in-process
fakes (`src/test/.../runner/mock/`), not a runtime mode.

`RunnerSelector` orders the runners by this worker's share of their slots and skips for
`ENV_RUNNER_UNAVAILABLE_COOLDOWN` any runner that answered `UNAVAILABLE`. The runner is the
authority on its load: over `RUNNER_MAX_EXECUTIONS` it answers `RESOURCE_EXHAUSTED` and the worker
tries the next runner. When none takes the dispatch, it waits in the retry queue.

## Recovery

The dispatch listener acks manually, and only after the run's terminal event was confirmed by the
broker. Each consumer thread holds one dispatch for the whole run.

| What happened                                  | What the worker does                                          |
|------------------------------------------------|---------------------------------------------------------------|
| Run ended (completed, failed, cancelled)       | ack                                                           |
| No runner took it                              | retry queue as the same run, ack                              |
| Stream lost after events (runner died)         | retry queue as the next run, ack                              |
| Message redelivered (its worker died)          | counted as a lost run, then as above                          |
| `ENV_DISPATCH_MAX_ATTEMPTS` runs lost          | `EXECUTION_FAILED`, copy to `<queue>.dlq`, ack                |
| Runner error (`INTERNAL`, `INVALID_ARGUMENT`, deadline) | `EXECUTION_FAILED`, ack                              |
| Body is not a dispatch                         | reject to `<queue>.dlq`                                        |

The retry queue `evaluation-runner.evaluation-dispatch-runner.retry` holds a message for
`ENV_DISPATCH_RETRY_DELAY` and dead-letters it back to the dispatch queue. The run number travels in
the `x-correcta-attempt` header. Run *n* uses the runner execution id `<dispatcherId>:<n>` and
publishes sequence numbers `(n - 1) * 1,000,000 + runner number`, so core-service applies a later
run over an earlier one without any change on its side.

The runner aborts an execution whose client disconnects, so a lost run does not keep running.

## Evaluation events

One persistent JSON message per runner `ExecutionEvent`, sent to exchange `correcta.evaluations` with
routing key `evaluation.events`. The queue `evaluation-orchestrator.evaluation-events` has a single
active consumer (`x-single-active-consumer`), so core-service applies events in publish order even with
several replicas. Each publish waits for the broker's confirm (`ENV_EVENTS_CONFIRM_TIMEOUT`). The
message id is `<dispatcherId>:<sequenceNumber>`. The `type` field names the event:

```text
EXECUTION_STARTED, COMPILATION_STARTED, COMPILATION_COMPLETED, TEST_CASE_STARTED,
TEST_CASE_COMPLETED, EXECUTION_COMPLETED, EXECUTION_FAILED, EXECUTION_CANCELLED
```

Every event carries `dispatcherId`, `dispatchingType`, `sequenceNumber` (from the runner, starts at 1)
and `occurredAt` (ISO-8601). A failed compilation is followed by `EXECUTION_COMPLETED`. When the gRPC
stream is lost, the worker publishes `EXECUTION_FAILED` itself with the next sequence number.

`TEST_CASE_COMPLETED.result.outputMatched` compares stdout with the expected output, ignoring line
endings, trailing whitespace on each line and trailing blank lines. It is null when the test case has
no expected output or did not exit normally with code 0.

Events of one dispatch leave at least `ENV_EVENTS_PUBLISH_DELAY` apart, so a student sees each step.
The runner's stream is still read at full speed; only publishing waits.

## Cancellation

evaluation-orchestrator publishes `{"dispatcherId": "..."}` on the fanout exchange
`correcta.evaluations.cancel`. Every worker instance reads it from its own exclusive queue. The instance
running the dispatch calls the runner's `Cancel`; the runner ends the stream with `EXECUTION_CANCELLED`.
The others remember the id for 15 minutes and, if the dispatch reaches them, publish
`EXECUTION_CANCELLED` without running it.

core-service (`io.correcta.evaluation.messaging.events`) consumes the events queue. It keeps a copy
of the models in `messaging/events/models`: change both together.

## Run

```bash
./gradlew build                          # needs JDK 17
```

From the workspace root, with the brokers of `local/compose.yaml` (`./local/run up`):

```bash
./local/run worker            # RabbitMQ localhost:5672
./local/run cluster-worker    # cluster RabbitMQ through ./local/run cluster-tunnels
```

Both listen on `WORKER_PORT` (default 8090). `WORKER_RUNNER_MODE` picks the mode (default `static`:
start a runner with `cd evaluation-testcase-runner && bun run start`). `kubernetes` looks in
`WORKER_KUBERNETES_NAMESPACE` (default `correcta`) through the current kubectl context.

## Configuration

| Variable                               | Default                       | Meaning                                       |
|----------------------------------------|-------------------------------|-----------------------------------------------|
| `ENV_RABBITMQ_URL`                     | (required)                    | `amqp://user:pass@host:5672`                  |
| `ENV_RABBITMQ_LISTENER_AUTO_STARTUP`   | `true`                        | `false` starts without consuming              |
| `ENV_RABBITMQ_LISTENER_PREFETCH`       | `1`                           | Messages in flight per consumer               |
| `ENV_RABBITMQ_LISTENER_CONCURRENCY`    | `1`                           | Initial consumers                             |
| `ENV_RABBITMQ_LISTENER_MAX_CONCURRENCY`| `4`                           | Maximum consumers = most dispatches run at once |
| `ENV_RABBITMQ_LISTENER_MAX_ATTEMPTS`   | `3`                           | Cancel listener only: attempts before dead-lettering |
| `ENV_DISPATCH_MAX_ATTEMPTS`            | `3`                           | Runs of one dispatch before `EXECUTION_FAILED` |
| `ENV_DISPATCH_RETRY_DELAY`             | `2s`                          | Wait in the retry queue                       |
| `ENV_RUNNER_MODE`                      | `kubernetes` (`static` in `local`) | `kubernetes` or `static` |
| `ENV_RUNNER_DEFAULT_SLOTS`             | `4`                           | Slots of a runner that does not say           |
| `ENV_RUNNER_UNAVAILABLE_COOLDOWN`      | `10s`                         | Skip time of a runner that answered `UNAVAILABLE` |
| `ENV_EVENTS_CONFIRM_TIMEOUT`           | `10s`                         | Longest wait for the broker confirm of one event |
| `ENV_EVENTS_PUBLISH_DELAY`             | `400ms`                       | Least time between two events of one dispatch |
| `ENV_KUBERNETES_MASTER_URL`            | (auto-detect)                 | API server; empty uses in-cluster or kubeconfig |
| `ENV_KUBERNETES_NAMESPACE`             | (client namespace)            | Namespace of the runner pods                  |
| `ENV_RUNNER_POD_NAME_LABEL`            | `correcta-evaluation-testcase-runner` | `app.kubernetes.io/name` label of the runner pods |
| `ENV_RUNNER_PORT_NAME`                 | `grpc`                        | Named container port of the runner            |
| `ENV_RUNNER_SLOTS_ANNOTATION`          | `correcta.io/runner-slots`    | Pod annotation with the runner's slots        |
| `ENV_KUBERNETES_RESYNC`                | `5m`                          | Full relist of runner pods                    |
| `ENV_RUNNER_TARGETS`                   | `localhost:50051`             | Static mode list, `host:port@slots,...`       |
| `ENV_RUNNER_PORT`                      | `50051`                       | Runner gRPC port when the pod has no named port |
| `ENV_RUNNER_EXECUTE_DEADLINE`          | `5m`                          | Deadline of the `Execute` stream              |
| `ENV_RUNNER_UNARY_DEADLINE`            | `5s`                          | Deadline of `Cancel` and `GetExecutionStatus` |
| `ENV_RUNNER_MAX_INBOUND_MESSAGE_BYTES` | `33554432`                    | Largest gRPC message accepted from the runner |
| `ENV_RUNNER_COMPILATION_TIME`          | `10s`                         | `compilation_limits.time_limit_ms`            |
| `ENV_RUNNER_COMPILATION_MEMORY_BYTES`  | `536870912`                   | `compilation_limits.memory_limit_bytes`       |
| `ENV_RUNNER_MAX_OUTPUT_BYTES`          | `1048576`                     | `max_output_bytes`                            |
| `ENV_RUNNER_MAX_PARALLEL_TEST_CASES`   | `1`                           | `max_parallel_test_cases`                     |

The runner rejects limits above its own caps (`RUNNER_MAX_*`). Keep the worker's limits at or below them.

## Kubernetes access

In kubernetes mode the worker watches pods, so its service account needs read access to pods in the
runner namespace. A missing permission fails the startup.

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: evaluation-worker
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: evaluation-worker-pod-reader
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: evaluation-worker-pod-reader
subjects:
  - kind: ServiceAccount
    name: evaluation-worker
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: evaluation-worker-pod-reader
```

Name the runner's gRPC container port `grpc` (or set `ENV_RUNNER_PORT_NAME`).
