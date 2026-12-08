# Delivery Guarantees

What to configure so that messages are neither lost nor duplicated.

## KDG Ch. 7: Reliable Data Delivery

- Reliability guarantees, replication
- Broker: replication factor, unclean leader election, minimum in-sync replicas, persisting to disk
- Reliable producers: acks, retries, error handling
- Reliable consumers: configuration, explicit commits
- Validating reliability: configuration, applications, production monitoring

## KDG Ch. 8: Exactly-Once Semantics

- Idempotent producer: how it works, limitations
- Transactions: use cases, what they solve and what they don't
- Transactional IDs and fencing
- Performance of transactions
