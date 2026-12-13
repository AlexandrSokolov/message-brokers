# todo: Kafka delivery guarantee settings — at-least-once vs exactly-once

Task (KDG ch. 8, Dec 13 2026): cards on which settings give at-least-once and which give exactly-once, separately for
the producer and the consumer; possibly several cards.

## Material

### At-least-once

- **Producer**
  - `acks=all`
  - `retries` unlimited (the default), `delivery.timeout.ms` long enough to outlast a leader election
  - the app handles the final send result: send again, store and send later, or report the failure
- **Topic / broker**
  - `replication.factor` ≥ 3
  - `min.insync.replicas` ≥ 2
  - `unclean.leader.election.enable=false`
- **Consumer**
  - commit only after processing: plain client — `enable.auto.commit=false` and commit after the batch; Spring — the
    default `ack-mode: batch`
  - `auto.offset.reset=earliest`
  - idempotent processing: duplicates still happen

### Exactly-once (consume → process → produce, Kafka only)

- **Producer** — everything from at-least-once, plus:
  - `enable.idempotence=true` — on by default since Kafka 3.0; needs `acks=all` and
    `max.in.flight.requests.per.connection` ≤ 5
  - `transactional.id` — Spring Boot: `spring.kafka.producer.transaction-id-prefix`
  - offsets committed inside the transaction — `sendOffsetsToTransaction()`; Spring's listener container does it
- **Consumer**
  - `isolation.level=read_committed`
- **Kafka Streams** — `processing.guarantee=exactly_once_v2`, nothing else

## Related deck files

- `1.1.13_Kafka_Producer_Config_Review.md`, `1.1.14_Kafka_Consumer_Config_Review.md`
- `1.3.01`–`1.3.05` in `3_Delivery_Guarantees`