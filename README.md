# corKafkaBridge

The **Kafka bridge** for [coraine](https://github.com/SEAMWARE/coraine): a `kafka.so` that delivers
notifications to Kafka topics, through [librdkafka](https://github.com/confluentinc/librdkafka) - its
one dependency (`librdkafka-dev` to build). A broker started without `--bridges kafka` never maps it.

What a Subscription says, and what the message looks like, is coraine's documentation:
[The Kafka bridge](https://github.com/SEAMWARE/coraine/blob/main/doc/kafka-bridge.md).

## What the plugin does

- It claims the notification scheme `kafka` and implements `BridgeDriver.notifyMessage` (bridge ABI 18):
  the endpoint's uri, the notification, its key and headers, and the endpoint's `notifierInfo`.
- One producer per list of servers and settings, kept: connections are reused. One idle for more than
  10 minutes is closed when another is made.
- A message is sent when every in-sync replica has it (`acks=all`, idempotent producer).
- A producer that has delivered rides out an outage: it tries again for 10 seconds. One that never has fails
  after about a second when no server of the list can be used - not there, or refusing the credentials or the
  certificate. The reason is in the broker's log, and the next notification starts with a new producer.
- Whether a server can be used is judged from librdkafka's statistics (each server's state and its connection
  attempts, four times a second), not from its "all brokers down": how often that is said depends on the version
  (checked: 2.3.0, 2.13.0, 2.16.0).
- A producer with a fatal error (librdkafka's: the idempotent producer lost its place) is replaced at the next
  notification.
- When the broker stops, the notifications on their way are finished first, 10 seconds at most.
- Notifications only: it has no Channels (a topic read into entities).

## Build

    make install                      # into /opt/seamware/plugins/bridge
    make RDKAFKA_DIR=<dir> install    # with a librdkafka elsewhere (its include/ and lib/)

The cor libraries are read from the directory beside this one (`COR_LIBS`). Without librdkafka's headers
nothing is built, and the makefile says so.

## Testing

    make unit            # the unit tests: no broker - test/unitTests/
    make unit-san        # ... under the address and undefined-behaviour sanitizers
    make unit-valgrind   # ... under valgrind
    make test            # the functional tests: a broker with this plugin, and a Kafka server
    make coverage        # both, and the lines that they ran

No Kafka is needed: the server is librdkafka's own mock cluster (`rdkafka_mock.h`, in
`librdkafka-dev`) - in the unit tests' process, and in `tools/kafkaMock.c`, compiled by the
functional tests. It knows no TLS and no SASL: of those, the settings handed to librdkafka are
what is tested. Where librdkafka must say something at a given moment - its statistics, a
fatal error, a delivery report - the unit test says it in its place. Together they reach every
line; keep it so.

The functional tests (`test/funcTests/cases/*.test`, run by corTest) start `coraine` from
`PATH` on port 19155 with ramDB - no database server; the Kafka server picks its own port.
`KAFKA_BROKER`, `KAFKA_PORT` and `KAFKA_TEST_DIR` override; the logs are in
`/tmp/kafka-bridge-test`. coraine's own suite has a test of this bridge too
(`subscription_notify_kafka`), and so has corNgsiV2 (`v2_notification_kafka`).
