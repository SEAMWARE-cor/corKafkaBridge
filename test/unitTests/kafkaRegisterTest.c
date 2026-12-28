//
// FILE            kafkaRegisterTest.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The plugin driven as the broker does it. Where it talks to Kafka, it does: librdkafka's own mock cluster is the server, in
// this process. Where librdkafka has to say something at a given moment, the test says it (fakeStart)
//
#include <arpa/inet.h>                                // htonl
#include <netinet/in.h>                               // struct sockaddr_in
#include <pthread.h>                                  // pthread_*
#include <stdio.h>                                    // snprintf
#include <stdlib.h>                                   // malloc, free
#include <string.h>                                   // strcmp, strcat, memset
#include <sys/socket.h>                               // socket, bind, listen, accept
#include <time.h>                                     // nanosleep
#include <unistd.h>                                   // close

#include <librdkafka/rdkafka.h>                       // rd_kafka_*
#include <librdkafka/rdkafka_mock.h>                  // rd_kafka_mock_*

#include "corBridge/BridgeDriver.h"                   // BridgeDriver, BridgeMessage
#include "corBridge/bridgeTestBroker.h"               // testBroker

#include "mocks.h"                                    // *Mock

extern void bridgeRegister(BridgeDriver* driverP);

static BridgeDriver driver;



// -----------------------------------------------------------------------------
//
// The plugin
//
static void driverStart(void)
{
  driver            = (BridgeDriver) { 0 };
  driver.abiVersion = BRIDGE_ABI_VERSION;
  bridgeRegister(&driver);
  COR_CHECK_INT(driver.init(NULL, &testBroker), BRIDGE_OK);
}

static int notify(const char* url, const char* payload, const char* info)
{
  BridgeMessage message = { url, payload, "urn:E1", NULL, info, false };

  return driver.notifyMessage(&message);
}

static long long msNow(void)
{
  struct timespec ts;

  __real_clock_gettime(CLOCK_MONOTONIC, &ts);
  return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000;
}

static void msSleep(int ms)
{
  nanosleep(&(struct timespec) { 0, ms * 1000000L }, NULL);
}



// -----------------------------------------------------------------------------
//
// The producers: how many made and closed, and the last one
//
static int         made   = 0;
static int         closed = 0;
static rd_kafka_t* lastP  = NULL;

static rd_kafka_t* newCounted(rd_kafka_type_t type, rd_kafka_conf_t* confP, char* why, size_t whySize)
{
  made += 1;
  return (lastP = __real_rd_kafka_new(type, confP, why, whySize));
}

static void destroyCounted(rd_kafka_t* rk)
{
  __atomic_add_fetch(&closed, 1, __ATOMIC_ACQ_REL);
  __real_rd_kafka_destroy(rk);
}

static void producersCount(void)
{
  rd_kafka_newMock     = newCounted;
  rd_kafka_destroyMock = destroyCounted;
}



// -----------------------------------------------------------------------------
//
// The server: librdkafka's mock cluster, one broker, and a reader of the topic "things"
//
static rd_kafka_t*              hostP;
static rd_kafka_mock_cluster_t* clusterP;
static rd_kafka_t*              readerP;
static char                     url[256];             // kafka://<the server>/things

static void serverStart(void)
{
  char             why[256];
  rd_kafka_conf_t* confP = rd_kafka_conf_new();

  hostP    = __real_rd_kafka_new(RD_KAFKA_PRODUCER, rd_kafka_conf_new(), why, sizeof(why));
  clusterP = rd_kafka_mock_cluster_new(hostP, 1);
  rd_kafka_mock_topic_create(clusterP, "things", 1, 1);
  snprintf(url, sizeof(url), "kafka://%s/things", rd_kafka_mock_cluster_bootstraps(clusterP));

  __real_rd_kafka_conf_set(confP, "bootstrap.servers", rd_kafka_mock_cluster_bootstraps(clusterP), why, sizeof(why));
  __real_rd_kafka_conf_set(confP, "group.id", "reader", why, sizeof(why));
  __real_rd_kafka_conf_set(confP, "fetch.wait.max.ms", "20", why, sizeof(why));
  readerP = __real_rd_kafka_new(RD_KAFKA_CONSUMER, confP, why, sizeof(why));
  rd_kafka_poll_set_consumer(readerP);

  rd_kafka_topic_partition_list_t* listP = rd_kafka_topic_partition_list_new(1);
  rd_kafka_topic_partition_list_add(listP, "things", 0)->offset = RD_KAFKA_OFFSET_BEGINNING;
  rd_kafka_assign(readerP, listP);
  rd_kafka_topic_partition_list_destroy(listP);
}

static void serverStop(void)
{
  rd_kafka_consumer_close(readerP);
  __real_rd_kafka_destroy(readerP);
  rd_kafka_mock_cluster_destroy(clusterP);
  __real_rd_kafka_destroy(hostP);
}

//
// messageNext - "<key>|<name>=<value>;...|<payload>" of the next message; "" if none comes
//
static const char* messageNext(int ms)
{
  static char         text[1024];
  long long           endMs    = msNow() + ms;
  rd_kafka_message_t* messageP = NULL;
  rd_kafka_headers_t* headersP;

  text[0] = 0;
  while ((messageP == NULL) && (msNow() < endMs))
  {
    messageP = rd_kafka_consumer_poll(readerP, 50);
    if ((messageP != NULL) && (messageP->err != RD_KAFKA_RESP_ERR_NO_ERROR))
    {
      rd_kafka_message_destroy(messageP);
      messageP = NULL;
    }
  }

  if (messageP == NULL)
    return text;

  int n = snprintf(text, sizeof(text), "%.*s|", (int) messageP->key_len, (messageP->key != NULL) ? (char*) messageP->key : "");

  if (rd_kafka_message_headers(messageP, &headersP) == RD_KAFKA_RESP_ERR_NO_ERROR)
  {
    const char* name;
    const void* value;
    size_t      size;

    for (size_t ix = 0; rd_kafka_header_get_all(headersP, ix, &name, &value, &size) == RD_KAFKA_RESP_ERR_NO_ERROR; ix++)
      n += snprintf(&text[n], sizeof(text) - n, "%s=%.*s;", name, (int) size, (const char*) value);
  }
  snprintf(&text[n], sizeof(text) - n, "|%.*s", (int) messageP->len, (char*) messageP->payload);
  rd_kafka_message_destroy(messageP);
  return text;
}



// -----------------------------------------------------------------------------
//
// Failures of the system
//
static int failAt = 0;                                // the n:th call from now; 0: none

static char* strdupFails(const char* s)
{
  return (--failAt == 0) ? NULL : __real_strdup(s);
}

static void* callocFails(size_t n, size_t size)
{
  (void) n;
  (void) size;
  return NULL;
}

static int noThread(pthread_t* tidP, const pthread_attr_t* attrP, void* (*func)(void*), void* arg)
{
  (void) tidP;
  (void) attrP;
  (void) func;
  (void) arg;
  return 11;                                          // EAGAIN
}

static rd_kafka_t* newFails(rd_kafka_type_t type, rd_kafka_conf_t* confP, char* why, size_t whySize)
{
  (void) type;
  (void) confP;                                       // still the caller's
  snprintf(why, whySize, "no");
  return NULL;
}

static time_t elevenMinutesOn(time_t* tP)
{
  return __real_time(tP) + 660;
}



COR_TEST(registerFillsWhatTheBrokerHas)
{
  BridgeDriver older = { .abiVersion = 17 };
  char         expected[64];

  bridgeRegister(&older);                             // a broker without notifyMessage
  COR_CHECK(older.notifyMessage == NULL);
  COR_CHECK_INT(older.abiVersion, BRIDGE_ABI_VERSION);

  driverStart();
  COR_CHECK_STR(driver.alias, "kafka");
  COR_CHECK_STR(driver.notifySchemes, "kafka");
  COR_CHECK(driver.notifyMessage != NULL);
  snprintf(expected, sizeof(expected), "kafka 0.1.0 (librdkafka %s)", rd_kafka_version_str());
  COR_CHECK_STR(driver.versionInfo(), expected);
  driver.close();

  testBroker.abiVersion = 17;
  COR_CHECK_INT(driver.init(NULL, &testBroker), BRIDGE_ERR);
}



COR_TEST(whatAMessageIs)
{
  serverStart();
  driverStart();

  BridgeMessage message = { url, "{\"id\":\"N\"}", "urn:E1", "{\"Content-Type\":\"application/json\",\"X-Plant\":\"north\",\"n\":1}", NULL, false };

  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_OK);
  COR_CHECK_STR(messageNext(5000), "urn:E1|Content-Type=application/json;X-Plant=north;|{\"id\":\"N\"}");

  message.key     = NULL;
  message.headers = "{}";
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_OK);
  COR_CHECK_STR(messageNext(5000), "||{\"id\":\"N\"}");

  //
  // More than Kafka takes in one message (1 MB): refused before it is sent
  //
  char* bigP = malloc(2000001);
  memset(bigP, 'x', 2000000);
  bigP[2000000]   = 0;
  message.payload = bigP;
  message.headers = "{\"a\":\"b\"}";
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);
  message.headers = NULL;
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);
  free(bigP);

  driver.close();
  serverStop();
}



COR_TEST(whatIsNotSent)
{
  static const char* urlV[] = { "http://a/b", "kafka://", "kafka://a", "kafka://a/", "kafka:///topic" };
  char longOne[3000];

  driverStart();
  producersCount();
  for (unsigned int ix = 0; ix < sizeof(urlV) / sizeof(urlV[0]); ix++)
  {
    if (COR_CHECK_INT(notify(urlV[ix], "{}", NULL), BRIDGE_BAD_INPUT) == false)
      COR_CHECK_STR(urlV[ix], "refused");
  }

  memset(longOne, 'a', sizeof(longOne));
  memcpy(longOne, "kafka://", 8);
  strcpy(&longOne[sizeof(longOne) - 3], "/t");
  COR_CHECK_INT(notify(longOne, "{}", NULL), BRIDGE_ERR);

  COR_CHECK_INT(notify("kafka://a/t", "{}", "[{\"key\":\"Kafka-Security-Protocol\",\"value\":\"TLS\"}]"), BRIDGE_ERR);    // not one of librdkafka's

  //
  // Without memory: not sent, rather than sent without its credentials or its headers
  //
  BridgeMessage message = { "kafka://a/t", "{}", NULL, "{\"a\":\"b\"}", "[]", false };

  strdupMock = strdupFails;
  for (int ix = 1; ix <= 4; ix++)                     // the url, the notifierInfo, the headers, the producer's key
  {
    failAt = ix;
    COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);
    COR_CHECK(failAt <= 0);                           // there was an n:th
  }
  strdupMock      = NULL;
  message.info    = "[";
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);
  message.info    = NULL;
  message.headers = "{";
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);

  callocMock = callocFails;
  COR_CHECK_INT(notify("kafka://a/t", "{}", NULL), BRIDGE_ERR);
  callocMock = NULL;
  COR_CHECK_INT(made, 0);

  pthread_createMock = noThread;
  COR_CHECK_INT(notify("kafka://a/t", "{}", NULL), BRIDGE_ERR);
  COR_CHECK_INT(made, 1);
  COR_CHECK_INT(closed, 1);
  pthread_createMock = NULL;

  rd_kafka_newMock = newFails;
  COR_CHECK_INT(notify("kafka://a/t", "{}", NULL), BRIDGE_ERR);
  driver.close();
}



// -----------------------------------------------------------------------------
//
// The settings (coraine's doc/kafka-bridge.md)
//
static char settings[1024];

static rd_kafka_conf_res_t setWritten(rd_kafka_conf_t* confP, const char* name, const char* value, char* why, size_t whySize)
{
  if ((strncmp(name, "sasl.", 5) == 0) || (strncmp(name, "security.", 9) == 0) || (strncmp(name, "enable.ssl.", 11) == 0))
    snprintf(&settings[strlen(settings)], sizeof(settings) - strlen(settings), "%s=%s ", name, value);

  return __real_rd_kafka_conf_set(confP, name, value, why, whySize);
}

static const char* settingsFor(const char* info, bool tlsInsecure)
{
  BridgeMessage message = { "kafka://a/t", "{}", NULL, NULL, info, tlsInsecure };

  settings[0]           = 0;
  rd_kafka_conf_setMock = setWritten;
  rd_kafka_newMock      = newFails;                   // the settings are all this is about
  COR_CHECK_INT(driver.notifyMessage(&message), BRIDGE_ERR);
  return settings;
}

#define KV(k, v)  "{\"key\":\"" k "\",\"value\":\"" v "\"}"

COR_TEST(theSettings)
{
  driverStart();
  COR_CHECK_STR(settingsFor(NULL, false), "");
  COR_CHECK_STR(settingsFor("{}", false), "");
  COR_CHECK_STR(settingsFor("[{\"key\":\"Kafka-User\"},{\"value\":\"x\"},{\"key\":1,\"value\":\"x\"},{\"key\":\"Kafka-User\",\"value\":1}," KV("Kafka-Key", "k") "]", false), "");
  COR_CHECK_STR(settingsFor("[" KV("Kafka-Security-Protocol", "SSL") "]", true), "security.protocol=SSL enable.ssl.certificate.verification=false ");
  COR_CHECK_STR(settingsFor("[" KV("Kafka-User", "u") "," KV("Kafka-Password", "p/@:") "," KV("Kafka-SASL-Mechanism", "SCRAM-SHA-512") "]", false),
                "security.protocol=SASL_SSL sasl.mechanisms=SCRAM-SHA-512 sasl.username=u sasl.password=p/@: ");
  COR_CHECK_STR(settingsFor("[" KV("Kafka-User", "u") "," KV("Kafka-Password", "p") "," KV("Kafka-SASL-Mechanism", "PLAIN") ","
                            KV("Kafka-Security-Protocol", "SASL_PLAINTEXT") "]", false),
                "security.protocol=SASL_PLAINTEXT sasl.mechanisms=PLAIN sasl.username=u sasl.password=p ");
  driver.close();
}



// -----------------------------------------------------------------------------
//
// Producers
//
COR_TEST(aProducerIsKept)
{
  char twice[512];

  serverStart();
  driverStart();
  producersCount();
  COR_CHECK_INT(notify(url, "1", NULL), BRIDGE_OK);
  COR_CHECK_INT(notify(url, "2", "[]"), BRIDGE_OK);
  COR_CHECK_INT(made, 1);
  COR_CHECK_STR(messageNext(5000), "urn:E1||1");
  COR_CHECK_STR(messageNext(5000), "urn:E1||2");

  snprintf(twice, sizeof(twice), "kafka://127.0.0.1:1,%s", &url[8]);     // other servers: another producer. The first one is dead
  COR_CHECK_INT(notify(twice, "3", NULL), BRIDGE_OK);
  COR_CHECK_INT(made, 2);
  COR_CHECK_INT(closed, 0);

  timeMock = elevenMinutesOn;                         // the two have not been used for ten minutes when the third is made
  snprintf(twice, sizeof(twice), "kafka://127.0.0.1:2,%s", &url[8]);
  COR_CHECK_INT(notify(twice, "4", NULL), BRIDGE_OK);
  COR_CHECK_INT(made, 3);
  COR_CHECK_INT(closed, 2);
  COR_CHECK_INT(notify(twice, "5", NULL), BRIDGE_OK);
  COR_CHECK_INT(made, 3);

  driver.close();
  COR_CHECK_INT(closed, 3);
  serverStop();
}



//
// An idempotent producer with a fatal error takes no message any more: the next notification has a new one
//
COR_TEST(aFatalError)
{
  serverStart();
  driverStart();
  producersCount();
  COR_CHECK_INT(notify(url, "1", NULL), BRIDGE_OK);
  COR_CHECK_INT(rd_kafka_test_fatal_error(lastP, RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER, "a gap"), RD_KAFKA_RESP_ERR_NO_ERROR);
  COR_CHECK_INT(notify(url, "2", NULL), BRIDGE_OK);
  COR_CHECK_INT(made, 2);
  COR_CHECK_INT(closed, 1);
  COR_CHECK_STR(messageNext(5000), "urn:E1||1");
  COR_CHECK_STR(messageNext(5000), "urn:E1||2");
  driver.close();
  serverStop();
}



//
// A server that hangs up before the handshake: librdkafka says connection after connection, never what is wrong
//
static void* hangsUp(void* arg)
{
  int fd;

  while ((fd = accept(*((int*) arg), NULL, NULL)) >= 0)
    close(fd);
  return NULL;
}

COR_TEST(noServerThatCanBeUsed)
{
  struct sockaddr_in addr   = { .sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK) };
  socklen_t          len    = sizeof(addr);
  int                fd     = socket(AF_INET, SOCK_STREAM, 0);
  char               hangUp[128];
  pthread_t          tid;

  bind(fd, (struct sockaddr*) &addr, sizeof(addr));
  listen(fd, 16);
  getsockname(fd, (struct sockaddr*) &addr, &len);
  __real_pthread_create(&tid, NULL, hangsUp, &fd);
  snprintf(hangUp, sizeof(hangUp), "kafka://127.0.0.1:%d/t", ntohs(addr.sin_port));

  const char* urlV[] = { "kafka://127.0.0.1:1/t", "kafka://127.0.0.1:1,127.0.0.1:2/t", hangUp };

  driverStart();
  producersCount();
  for (int ix = 0; ix < 3; ix++)
  {
    long long start = msNow();

    COR_CHECK_INT(notify(urlV[ix], "{}", NULL), BRIDGE_ERR);
    COR_CHECK(msNow() - start < 5000);                // "about a second"; not the 10 of a server that has delivered
    COR_CHECK_INT(made, ix + 1);
    COR_CHECK_INT(closed, ix + 1);                    // one that failed is not kept
  }
  driver.close();

  shutdown(fd, SHUT_RDWR);
  pthread_join(tid, NULL);
  close(fd);
}



// -----------------------------------------------------------------------------
//
// fakeStart - librdkafka played by the test: rd_kafka_poll says the statistics of statsNow, a message is on its way until
//             messageDone - or a purge
//
static int            (*statsCb)(rd_kafka_t*, char*, size_t, void*);
static void           (*deliveryCb)(rd_kafka_t*, const rd_kafka_message_t*, void*);
static void*           opaqueV[8];                    // of each producer, in the order they were made
static char            rkV[8];                        // ... and what stands for them
static pthread_mutex_t fakeMutex  = PTHREAD_MUTEX_INITIALIZER;
static const char*     statsNow   = NULL;
static rd_kafka_t*     inFlightRkV[4];                // the messages on their way: each its producer, and its opaque
static void*           inFlightV[4];
static int             inFlight   = 0;
static int             done       = 0;                // of them, to be reported
static int             polls      = 0;
static int             purges     = 0;
static int             fakeMs     = 100000;           // the clock, 100 ms for each poll
static rd_kafka_resp_err_t doneErr = RD_KAFKA_RESP_ERR_NO_ERROR;
static rd_kafka_resp_err_t fatal   = RD_KAFKA_RESP_ERR_NO_ERROR;

static void statsCbTaken(rd_kafka_conf_t* confP, int (*cb)(rd_kafka_t*, char*, size_t, void*))                       { (void) confP; statsCb    = cb; }
static void deliveryCbTaken(rd_kafka_conf_t* confP, void (*cb)(rd_kafka_t*, const rd_kafka_message_t*, void*))       { (void) confP; deliveryCb = cb; }
static void opaqueTaken(rd_kafka_conf_t* confP, void* opaque)                                                       { (void) confP; opaqueV[made] = opaque; }

static rd_kafka_t* fakeNew(rd_kafka_type_t type, rd_kafka_conf_t* confP, char* why, size_t whySize)
{
  (void) type;
  (void) why;
  (void) whySize;
  rd_kafka_conf_destroy(confP);
  return (rd_kafka_t*) &rkV[made++];
}

static void fakeDestroy(rd_kafka_t* rk)
{
  (void) rk;
  __atomic_add_fetch(&closed, 1, __ATOMIC_ACQ_REL);
}

static rd_kafka_resp_err_t fakeFatal(rd_kafka_t* rk, char* why, size_t whySize)
{
  (void) rk;
  (void) why;
  (void) whySize;
  return fatal;
}

static rd_kafka_error_t* fakeProduce(rd_kafka_t* rk, const rd_kafka_vu_t* vuV, size_t vus)
{
  pthread_mutex_lock(&fakeMutex);
  for (size_t ix = 0; ix < vus; ix++)
  {
    if (vuV[ix].vtype == RD_KAFKA_VTYPE_OPAQUE)
    {
      inFlightRkV[inFlight] = rk;
      inFlightV[inFlight++] = vuV[ix].u.ptr;
    }
  }
  pthread_mutex_unlock(&fakeMutex);
  return NULL;
}

static rd_kafka_resp_err_t fakePurge(rd_kafka_t* rk, int flags)
{
  (void) rk;
  (void) flags;
  pthread_mutex_lock(&fakeMutex);
  purges++;
  done    = inFlight;
  doneErr = RD_KAFKA_RESP_ERR__PURGE_QUEUE;
  pthread_mutex_unlock(&fakeMutex);
  return RD_KAFKA_RESP_ERR_NO_ERROR;
}

static int fakePoll(rd_kafka_t* rk, int ms)
{
  rd_kafka_message_t message = { 0 };
  void*              opaque  = opaqueV[(char*) rk - rkV];

  (void) ms;
  msSleep(1);

  pthread_mutex_lock(&fakeMutex);
  char* json = (statsNow != NULL) ? __real_strdup(statsNow) : NULL;
  bool  report = (done > 0) && (inFlightRkV[inFlight - 1] == rk);    // the last one sent first
  if (report == true)
  {
    done             -= 1;
    message.err       = doneErr;
    message._private  = inFlightV[--inFlight];
  }
  polls  += 1;
  fakeMs += 100;
  pthread_mutex_unlock(&fakeMutex);

  if (json != NULL)
  {
    statsCb(rk, json, strlen(json), opaque);
    free(json);
  }
  if (report == true)
    deliveryCb(rk, &message, opaque);
  return 0;
}

static int fakeClock(clockid_t clock, struct timespec* tsP)
{
  if (clock != CLOCK_MONOTONIC)
    return __real_clock_gettime(clock, tsP);
  pthread_mutex_lock(&fakeMutex);
  tsP->tv_sec  = fakeMs / 1000;
  tsP->tv_nsec = (fakeMs % 1000) * 1000000L;
  pthread_mutex_unlock(&fakeMutex);
  return 0;
}

static void fakeStart(void)
{
  rd_kafka_newMock                = fakeNew;
  rd_kafka_destroyMock            = fakeDestroy;
  rd_kafka_conf_set_stats_cbMock  = statsCbTaken;
  rd_kafka_conf_set_dr_msg_cbMock = deliveryCbTaken;
  rd_kafka_conf_set_opaqueMock    = opaqueTaken;
  rd_kafka_pollMock               = fakePoll;
  rd_kafka_purgeMock              = fakePurge;
  rd_kafka_producevaMock          = fakeProduce;
  rd_kafka_fatal_errorMock        = fakeFatal;
  clock_gettimeMock               = fakeClock;
}

static int get(int* iP)
{
  pthread_mutex_lock(&fakeMutex);
  int i = *iP;
  pthread_mutex_unlock(&fakeMutex);
  return i;
}

static bool await(int* iP, int n)
{
  for (int ix = 0; (ix < 5000) && (get(iP) < n); ix++)
    msSleep(1);
  return get(iP) >= n;
}

static void statsSet(const char* stats)
{
  pthread_mutex_lock(&fakeMutex);
  statsNow = stats;
  pthread_mutex_unlock(&fakeMutex);
}

static void messageDone(rd_kafka_resp_err_t err)
{
  pthread_mutex_lock(&fakeMutex);
  doneErr = err;
  done    = inFlight;
  pthread_mutex_unlock(&fakeMutex);
}

static int result = 99;

static void* notifyThread(void* arg)
{
  int r = notify((arg != NULL) ? (const char*) arg : "kafka://a/t", "{}", NULL);

  pthread_mutex_lock(&fakeMutex);
  result = r;
  pthread_mutex_unlock(&fakeMutex);
  return NULL;
}



//
// The statistics (librdkafka's STATISTICS.md) that do not mean "no server can be used": the message is waited for
//
#define SERVER(source, state, connects)  "\"" source state "\":{\"source\":\"" source "\",\"state\":\"" state "\",\"connects\":" connects "}"

COR_TEST(serversThatMayStillBeUsed)
{
  static const char* statsV[] =
  {
    "not json",
    "{}",
    "{\"brokers\":[]}",
    "{\"brokers\":{}}",
    "{\"brokers\":{\"a\":{}}}",
    "{\"brokers\":{\"a\":{\"source\":\"configured\",\"state\":\"DOWN\"}}}",
    "{\"brokers\":{" SERVER("internal", "INIT", "0") "}}",
    "{\"brokers\":{" SERVER("configured", "INIT", "0") "}}",                                         // not tried yet
    "{\"brokers\":{" SERVER("configured", "DOWN", "1") "}}",                                         // once: the next attempt may be another address
    "{\"brokers\":{" SERVER("configured", "DOWN", "5") "," SERVER("configured", "CONNECT", "5") "}}",
    "{\"brokers\":{" SERVER("configured", "DOWN", "5") "," SERVER("learned", "UP", "1") "}}"
  };
  pthread_t tid;

  fakeStart();
  driverStart();
  __real_pthread_create(&tid, NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 1));

  for (unsigned int ix = 0; ix < sizeof(statsV) / sizeof(statsV[0]); ix++)
  {
    statsSet(statsV[ix]);
    COR_CHECK(await(&polls, get(&polls) + 12));       // more than a second of it
    if (COR_CHECK_INT(get(&purges), 0) == false)
      COR_CHECK_STR(statsV[ix], "not down");
  }

  statsSet("{\"brokers\":{" SERVER("internal", "INIT", "0") "," SERVER("configured", "DOWN", "2") "," SERVER("learned", "TRY_CONNECT", "2") "}}");
  pthread_join(tid, NULL);
  COR_CHECK_INT(result, BRIDGE_ERR);
  COR_CHECK_INT(closed, 1);
  driver.close();
}



//
// One that has delivered rides out an outage: its messages are not given up, however long the servers are down
//
COR_TEST(anOutage)
{
  pthread_t tid;

  fakeStart();
  driverStart();
  __real_pthread_create(&tid, NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 1));
  messageDone(RD_KAFKA_RESP_ERR_NO_ERROR);
  pthread_join(tid, NULL);
  COR_CHECK_INT(result, BRIDGE_OK);

  //
  // Another one, made after it
  //
  __real_pthread_create(&tid, NULL, notifyThread, "kafka://b/t");
  COR_CHECK(await(&inFlight, 1));
  messageDone(RD_KAFKA_RESP_ERR_NO_ERROR);
  pthread_join(tid, NULL);
  COR_CHECK_INT(made, 2);

  statsSet("{\"brokers\":{" SERVER("configured", "DOWN", "9") "}}");
  __real_pthread_create(&tid, NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 1));
  COR_CHECK(await(&polls, get(&polls) + 20));
  COR_CHECK_INT(get(&purges), 0);
  messageDone(RD_KAFKA_RESP_ERR__MSG_TIMED_OUT);      // librdkafka's own end of it
  pthread_join(tid, NULL);
  COR_CHECK_INT(result, BRIDGE_ERR);
  COR_CHECK_INT(made, 2);
  COR_CHECK_INT(closed, 1);                           // the one that failed; the other is kept
  driver.close();
  COR_CHECK_INT(closed, 2);
}



//
// Two notifications on a producer, and a fatal error: the third gets a new one, the last of the two closes the old one
//
COR_TEST(aFatalErrorWithNotificationsOnTheirWay)
{
  pthread_t tidV[2];

  fakeStart();
  driverStart();
  __real_pthread_create(&tidV[0], NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 1));
  __real_pthread_create(&tidV[1], NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 2));
  COR_CHECK_INT(made, 1);

  fatal = RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER;
  pthread_createMock = noThread;                      // it needs no thread to be seen that it is made
  COR_CHECK_INT(notify("kafka://a/t", "{}", NULL), BRIDGE_ERR);
  COR_CHECK_INT(made, 2);
  COR_CHECK_INT(closed, 1);                           // that one; the two are still on the first
  COR_CHECK_INT(get(&inFlight), 2);

  messageDone(RD_KAFKA_RESP_ERR__FATAL);
  pthread_join(tidV[0], NULL);
  pthread_join(tidV[1], NULL);
  COR_CHECK_INT(result, BRIDGE_ERR);
  COR_CHECK_INT(closed, 2);
  driver.close();
  COR_CHECK_INT(closed, 2);
}



//
// The broker stops with a notification on its way - a periodic Subscription's: close waits for it, and no other is taken
//
static int closeCalled   = 0;
static int closeReturned = 0;

static void* closeThread(void* arg)
{
  (void) arg;
  __atomic_store_n(&closeCalled, 1, __ATOMIC_RELEASE);
  driver.close();
  pthread_mutex_lock(&fakeMutex);
  closeReturned = 1;
  pthread_mutex_unlock(&fakeMutex);
  return NULL;
}

COR_TEST(closeWithANotificationOnItsWay)
{
  pthread_t tid;
  pthread_t closeTid;

  fakeStart();
  driverStart();
  __real_pthread_create(&tid, NULL, notifyThread, NULL);
  COR_CHECK(await(&inFlight, 1));
  __real_pthread_create(&closeTid, NULL, closeThread, NULL);

  while (__atomic_load_n(&closeCalled, __ATOMIC_ACQUIRE) == 0)
    msSleep(1);
  msSleep(50);
  COR_CHECK_INT(get(&closeReturned), 0);
  COR_CHECK_INT(__atomic_load_n(&closed, __ATOMIC_ACQUIRE), 0);
  COR_CHECK_INT(notify("kafka://b/t", "{}", NULL), BRIDGE_ERR);
  COR_CHECK_INT(made, 1);

  messageDone(RD_KAFKA_RESP_ERR_NO_ERROR);
  pthread_join(tid, NULL);
  pthread_join(closeTid, NULL);
  COR_CHECK_INT(result, BRIDGE_OK);
  COR_CHECK_INT(closed, 1);
}
