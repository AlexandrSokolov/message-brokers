### Kafka consumer — how is delivery guaranteed?
<details><summary>Show answer</summary>

By committing only what was handled.

- **Offset** — a growing number Kafka gives each message inside a partition; it marks a position in that partition.
- **Position** — kept in the consumer's memory: where the next `poll()` reads from. It moves forward as soon as
  `poll()` returns messages, before they are handled.
- **Committed offset** — kept by Kafka in the internal topic `__consumer_offsets`: how far the consumer has confirmed
  handling. Used only when the consumer starts or takes over partitions.

Commit only after handling, and after a failure move the position back. Then nothing is lost: after a crash, reading
restarts from the last commit and repeats what came after it. This is at-least-once — the handler must be safe to
repeat.

</details>

### Plain `KafkaConsumer`, handling a message fails — what happens?
<details><summary>Show answer</summary>

The failed messages are skipped, unless your code moves back.

- **Consumer alive** — the next `poll()` reads on from its position, past the failed messages.
- **Auto-commit (on by default)** — commits that position on a later `poll()`, so even after a crash no consumer reads
  them again: they are lost.
- **To get at-least-once** — turn auto-commit off, commit after handling (`commitSync()`), and on failure call `seek()`
  back to the failed message.

Example, committed offset = 100:
1. `poll()` returns messages 100–109; position = 110, committed still 100.
2. Handling fails at message 105.
3. Next `poll()` reads from position 110 — messages 105–109 are skipped.
4. Auto-commit commits 110.
5. The consumer crashes; the next one starts from committed 110 — 105–109 are never read again.

The plain client gives the tools; the guarantee is your code.

</details>

### Spring Kafka, handling a message fails — what happens?
<details><summary>Show answer</summary>

TODO

The failed message is read again.

- **A wrapper around `KafkaConsumer`** — its listener container calls `poll()` and then your `@KafkaListener`.
- **Commit after success** — Spring commits only after the listener returns without an exception; Kafka's
  auto-commit is off.
- **On an exception** — the error handler (`DefaultErrorHandler`) calls `seek()` back to the failed message, so the
  next `poll()` returns it again.
- **Retries run out** (default: 10 tries) — the message is logged and skipped, unless you configure a recoverer that
  sends it to a dead-letter topic.

Example, committed offset = 100:
1. `poll()` returns messages 100–109; position = 110.
2. The listener handles 100–104, then throws on 105.
3. The error handler calls `seek()` → position = 105.
4. Next `poll()` returns 105–109 again.
5. If 105 still fails after 10 tries, it is logged and skipped; position moves to 106 and reading goes on.

At-least-once is built in — but only up to the retry limit.

</details>


# TODO — Kafka: delivery guarantees, commits, consumer groups

Где остановились: [KDG] Глава 1, раздел **Producers and Consumers** (шаг 1 Learning Path).
Следующий раздел книги после этого: **Brokers and Clusters**.
Все карточки складываем в `08_Integration/6_Message_Brokers/Kafka/Kafka_Messages_&_Keys.md`.

## Уже готово (в файле)

1. Kafka message — which format?
2. What is a Kafka topic?
3. Kafka — how does it scale?
4. Kafka message — how is its partition chosen?
5. Kafka scenario: two shops in one partition — what happens? (hot key, custom partitioner)
6. Kafka — how is message order kept?
7. Partitions added to a Kafka topic — what happens?
8. Kafka topic — reduce the number of partitions?
9. Partitions added — old messages of the same key?
10. Kafka consumer or broker dies — what happens to partitions?
11. Kafka — how does it improve performance?
12. Kafka batching — what does it cost?
13. Kafka — change or delete one message?

## Осталось сделать

### A. Delivery guarantees — сначала обсудить на свежую голову, потом карточки

План: 1 общая карточка + 1 по голому `KafkaConsumer` + 1 по Spring Kafka.
Черновики есть, но НЕ согласованы — переписать после обсуждения.

Что разобрать по пунктам:

1. **Два разных числа у консюмера**
   - **Position** — в памяти клиентской библиотеки консюмера: с какого offset читать на следующем `poll()`.
     Сдвигается сразу, когда `poll()` вернул сообщения, ещё до обработки.
   - **Committed offset** — хранит Kafka (топик `__consumer_offsets`): докуда обработка подтверждена.
     Используется только при старте консюмера или когда ему передали партиции.
   - Брокер НЕ смотрит на committed при каждом poll — позицию в запросе задаёт сам консюмер.
   - Моя путаница: был уверен, что брокер сам выдаёт «следующее после закоммиченного» на каждом poll.

2. **Кто есть кто в Java**
   - `kafka-clients` (Apache Kafka) — класс `KafkaConsumer`, знает протокол. Методы: `poll()`, `position()`,
     `committed()`, `seek()`, `commitSync()`. В Javadoc — раздел «Offsets and Consumer Position».
   - Spring Kafka — обёртка: listener container внутри создаёт тот же `KafkaConsumer`, крутит `poll()`,
     вызывает мой `@KafkaListener`, коммитит, обрабатывает ошибки.
   - Моя путаница: думал, что это две разные реализации poll. Реализация одна, Spring добавляет логику сверху.

3. **Голый `KafkaConsumer`: обработка упала, консюмер жив**
   - Пример: committed = 100, `poll()` вернул 100–109, position = 110, упало на 105.
   - Следующий `poll()` читает с 110 → 105–109 пропущены.
   - Auto-commit (по умолчанию включён) закоммитит 110 → даже после падения консюмера 105–109 никто не перечитает.
   - Гарантию делаешь сам: выключить auto-commit, коммитить после обработки, при ошибке `seek()` назад.

4. **Spring Kafka: три разных «батча» — не путать**
   - **Poll всегда возвращает пачку** (до `max.poll.records`, по умолчанию 500) — при любом listener.
   - **AckMode BATCH (по умолчанию)** — про МОМЕНТ коммита: коммит после обработки всей пачки из poll.
   - **Тип listener** — про то, как пачка отдаётся моему коду:
     - listener на один record (мой обычный случай) — по одному, последовательно, в одном потоке;
     - listener на `List` — вся пачка одним вызовом.

5. **Spring Kafka: обработка упала, консюмер жив** (проверено по документации Spring Kafka)
   - Listener на один record, poll вернул 100–109, упало на 105:
     - контейнер перед вызовом error handler коммитит уже обработанное (100–104) → committed = 105;
     - `DefaultErrorHandler` делает `seek` на 105;
     - следующий poll вернёт 105–109; 100–104 повторно НЕ придут.
   - Listener на `List`, обычное исключение → откат на начало пачки, снова придут 100–109.
   - Listener на `List` + `BatchListenerFailedException` с указанием упавшего → до него коммит, повтор с него.
   - Повторы закончились (по умолчанию 10 попыток) → сообщение логируется и ПРОПУСКАЕТСЯ,
     если не настроен recoverer в dead-letter topic.
   - Моя путаница: был уверен, что при ошибке Spring всегда заново отдаёт всю пачку (100–109).

6. **Сообщение упало vs консюмер умер — разное поведение, разное количество дублей**
   - Сообщение упало, консюмер жив → повтор с упавшего сообщения (record listener) или с начала пачки (`List`).
   - Консюмер умер → новый владелец партиции начинает с последнего committed offset.
     При AckMode BATCH коммит только после всей пачки: умер на 107 → новый начнёт со 100 → 100–106 дублями.

7. **Общий вывод для общей карточки**
   - Гарантия зависит не от того, с какой позиции идёт poll (position почти всегда впереди коммита — это нормально),
     а от того, ЧТО и КОГДА коммитится: коммитить только обработанное и откатывать позицию после ошибки
     → at-least-once (без потерь, с дублями → обработчик должен быть идемпотентным).

8. **Отдельной темой, не сейчас:** коммит ДО обработки = at-most-once — сознательный выбор, когда потеря допустима
   (метрики, GPS-пинги). Это не «переложить куда-то ещё».

### B. Consumer group — карточка с мотивацией

- Много консюмеров делят один топик; каждую партицию в группе читает только один консюмер — **ownership**.
- Зачем: масштабирование чтения + консюмер выпал → его партиции забирают остальные.
- Пример из книги (Figure 1-6): 4 партиции, 3 консюмера — двое по одной партиции, третий две.

### C. Отложено до глав 3 и 4 (не забыть)

- Продюсер: буфер по партициям, повтор батча целиком при сбое, дубли при потерянном подтверждении,
  идемпотентный продюсер (по умолчанию с Kafka 3.0).
- Размер батча задаётся двумя настройками (максимальный размер + сколько ждать) — отдельная карточка.
- Уменьшение размера: сжатие vs смена формата (Avro/Protobuf) — сжатие на бинарных форматах даёт меньше, но не ноль.
