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
- Notifications only: it has no Channels (a topic read into entities).

## Build

    make install                      # into /opt/seamware/plugins/bridge
    make RDKAFKA_DIR=<dir> install    # with a librdkafka elsewhere (its include/ and lib/)

The cor libraries are read from the directory beside this one (`COR_LIBS`). Without librdkafka's headers
nothing is built, and the makefile says so.

Its functional tests are coraine's: `subscription_notify_kafka` (NGSI-LD) and corNgsiV2's
`v2_notification_kafka`, both against librdkafka's own mock cluster.
