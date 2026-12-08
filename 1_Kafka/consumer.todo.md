### Spring Kafka consumer, a message can't be deserialized — what happens?
<details><summary>Show answer</summary>

With a plain deserializer, an endless loop (poison pill); with `ErrorHandlingDeserializer`, the record goes to the
error handler.

- **Plain deserializer** — fails inside `poll()`, before Spring: the record reaches neither the listener nor the error
  handler; the next `poll()` reads it again from the same offset and fails again — the partition is stuck.
- **`ErrorHandlingDeserializer`** — catches the failure, puts the exception into a record header and passes the record
  on; the container sees it and hands the record to the error handler, e.g. to a dead-letter topic, instead of the
  listener.

</details>

### Spring Kafka consumer, deserializer wrapped by `ErrorHandlingDeserializer` — how is the real one configured?
<details><summary>Show answer</summary>

Through properties: the wrapper is set as the deserializer, the real one as its delegate, and the real one's settings
pass through the wrapper.

- set the wrapper — `value-deserializer`;
- name the real deserializer — `spring.deserializer.value.delegate.class` (`…key.delegate.class` for keys);
- configure the real one — its own properties, e.g. `spring.json.*`; the wrapper passes all properties on to it.

```yaml
spring:
  kafka:
    consumer:
      # The wrapper: a failed deserialization goes to the error handler instead of failing poll() forever.
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        # The real deserializer inside the wrapper.
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JacksonJsonDeserializer
        # Settings of the real deserializer, passed through by the wrapper:
        # ignore the sender's type headers, always read the value as LoginEvent.
        spring.json.use.type.headers: false
        spring.json.value.default.type: com.example.LoginEvent
```

</details>

### Kafka producer vs consumer, serialization fails — who can catch it?
<details><summary>Show answer</summary>

On the producer, the app's own code; on the consumer, only a wrapper around the deserializer.

- **Producer** — serialization runs inside `send()`, in the caller's thread: a `try/catch` around `send()` catches it,
  no wrapper needed.
- **Consumer** — deserialization runs inside `poll()`, in the listener container, before the listener: the app's code
  never sees it, so `ErrorHandlingDeserializer` must catch it and pass it to the error handler.

</details>