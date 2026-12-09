# Practice — Kafka reliable delivery (KDG ch. 7)

Source: *Kafka: The Definitive Guide*, ch. 7 — whole chapter, not only "Validating System Reliability".
Practice repo: `kafka-lab`. Each case: expected result written down first, then run, then compare.
Tools: `kafka-verifiable-producer.sh` / `kafka-verifiable-consumer.sh` (counts sent vs read); fault injection —
`docker stop` / `docker kill` / `docker pause`, network latency and loss with `tc` or Toxiproxy, Kafka's Trogdor.
This kind of practice — breaking things on purpose to see what happens — is called chaos engineering
(fault injection).

## 1. Replication and in-sync replicas

- [ ] Look at a topic with 3 replicas: who is the leader, who are the followers, which replicas are in the ISR
  (`kafka-topics --describe`).
- [ ] Slow down one follower (network latency) — watch it drop out of the ISR after `replica.lag.time.max.ms`;
  watch producer `acks=all` latency before and after it drops out.
- [ ] Remove the latency — watch the replica catch up and return to the ISR.
- [ ] `docker pause` a broker longer than `broker.session.timeout.ms` — it counts as dead; shorter — it doesn't.
- [ ] Check the high watermark: the leader has newer messages than the consumer can read while a follower lags.

## 2. Broker and topic settings

- [ ] `replication.factor=1`: restart its broker — the partition is offline.
- [ ] `replication.factor=3`: kill 1, then 2 brokers — the topic still reads and writes.
- [ ] Auto-created topic: check which replication factor it got (`default.replication.factor`).
- [ ] Topic-level override: cluster default strict, one topic relaxed (`min.insync.replicas`, unclean election).
- [ ] `broker.rack`: brokers with rack labels — create a topic and check that copies of a partition sit in
  different racks; without labels — check where they land.
- [ ] `min.insync.replicas=2`, 3 replicas: kill 1 broker — writes go on; kill 2 — producer with `acks=all` gets
  `NotEnoughReplicasException`, consumer still reads; bring one back — writes resume after it catches up.
- [ ] Same with `acks=1`: writes still accepted with only the leader alive — see why this is risky.

## 3. Leader election and unclean election

- [ ] Kill the leader: measure how long until producer and consumer work as usual; check that no committed message
  is lost.
- [ ] Unclean election off: make both followers drop out of sync, then kill the leader — the partition stays offline.
- [ ] Unclean election on, same steps: an out-of-sync replica becomes the leader — produce more messages, then bring
  the old leader back: see offsets reused, old messages deleted, consumers that read old vs new data.
- [ ] Turn unclean election on temporarily to recover, then off again.

## 4. Persisting to disk

- [ ] Default (no flush settings): produce, confirm, kill all brokers with `docker kill` (no clean shutdown) —
  check what survived.
- [ ] Topic with `flush.messages=1`: compare producer throughput with and without it.

## 5. Producer

- [ ] `acks=1`, leader killed right after the ack, before replication — message lost for the producer, never seen by
  consumers.
- [ ] `acks=all`, leader killed mid-stream — producer retries through `LEADER_NOT_AVAILABLE` / `NOT_LEADER`;
  no loss with retries; loss when retries are off and the error is ignored.
- [ ] `acks=0`: stop the whole cluster — the producer reports no errors.
- [ ] `acks=1` under high load: watch under-replicated partitions appear.
- [ ] `delivery.timeout.ms` shorter than the leader election: the producer gives up before the cluster is back;
  longer: it survives.
- [ ] Watch WARN logs "retrying (N attempts left)" and ERROR logs when retries run out.
- [ ] Non-retriable errors: a message too large; serialization failure — see they are not retried.
- [ ] Idempotence on vs off with retries: check duplicates after a lost broker answer.

## 6. Consumer

- [ ] `auto.offset.reset=earliest` vs `latest` for a new group: what is read, what is skipped.
- [ ] Auto-commit with processing in the poll loop: kill the consumer — count the duplicates.
- [ ] Auto-commit with processing in another thread: kill the consumer — find records committed but never processed.
- [ ] Commit frequency: commit per record vs per batch — compare throughput and duplicates after a crash.
- [ ] Record #30 fails, #31 succeeds: commit #31 — see #30 is never processed again.
- [ ] Retriable error (database down): pause-and-retry with `pause()`; then the retry-topic variant; then Spring
  `DefaultErrorHandler` with back-off and `@RetryableTopic`.
- [ ] Rebalance: commit in `onPartitionsRevoked`; start/stop consumers and count duplicates.
- [ ] Consumer with state across polls (e.g. a moving average): restart it — state lost; then save state to a results
  topic with the offset commit.

## 7. Validate configuration (verifiable producer and consumer)

- [ ] Run `VerifiableProducer` and `VerifiableConsumer` with the real producer settings; compare sent vs read counts.
- [ ] Scenario: kill the leader.
- [ ] Scenario: restart the controller — how long until the system resumes.
- [ ] Scenario: rolling restart of all brokers — no message lost.
- [ ] Scenario: unclean election (kill all replicas one by one, start an out-of-sync one) — what is needed to resume.

## 8. Validate the application under failures

For each: write the expected behavior first (e.g. "consumer restart: short pause, at most 1,000 duplicates").

- [ ] Client loses its connection to one broker.
- [ ] High latency between client and broker.
- [ ] Disk full on a broker.
- [ ] Hanging disk ("brown out"): the disk answers very slowly.
- [ ] Leader election.
- [ ] Rolling restart of brokers.
- [ ] Rolling restart of consumers.
- [ ] Rolling restart of producers.

## 9. Monitoring reliability (cases in `operability-lab`)

- [ ] Producer metrics `record-error-rate`, `record-retry-rate` in Prometheus/Grafana during a leader kill.
- [ ] Consumer lag: normal fluctuation vs a consumer that keeps falling behind; think about an alert on the trend.
- [ ] End-to-end: count produced vs consumed per second, and produce→consume delay from the record timestamp.
- [ ] Broker metrics `FailedProduceRequestsPerSec`, `FailedFetchRequestsPerSec` during broker maintenance — see the
  expected `NOT_LEADER_FOR_PARTITION` errors.
