//
// FILE            kafkaRegister.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The Kafka bridge - notifications published to a Kafka topic, through librdkafka.
//
// A Subscription whose notification.endpoint.uri is kafka:// is published through notifyMessage(), bridge ABI 18.
// Everything about the delivery is in the Subscription:
//
//   uri           kafka://<host>[:<port>][,<host>[:<port>]]*/<topic>
//   notifierInfo  Kafka-User, Kafka-Password, Kafka-SASL-Mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512),
//                 Kafka-Security-Protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL - default PLAINTEXT, SASL_SSL with
//                 a Kafka-User). Kafka-Key is the broker's to read: it gives the key with the message
//
// The message is the Notification alone: what HTTP has in its headers are the message's headers.
//
// One producer per set of servers and settings, kept between notifications (librdkafka's connects take tens of
// milliseconds, and its threads are for a long life). A notification is delivered when every in-sync replica has it
// (acks=all), and in the order given (enable.idempotence); one that is not within 10 seconds has failed.
//
#include <stdbool.h>                                  // bool
#include <stdio.h>                                    // snprintf
#include <stdlib.h>                                   // calloc, free
#include <string.h>                                   // strchr, strcmp, strlen, strdup, memset
#include <strings.h>                                  // strcasecmp
#include <pthread.h>                                  // pthread_mutex_*, pthread_cond_*, pthread_create, pthread_join
#include <time.h>                                     // clock_gettime

#include <librdkafka/rdkafka.h>                       // rd_kafka_*

#include "corLog/corLog.h"                            // COR_W
#include "corAlloc/CorAlloc.h"                        // CorAlloc
#include "corAlloc/corAllocBufferInit.h"              // corAllocBufferInit
#include "corAlloc/corAllocBufferReset.h"             // corAllocBufferReset
#include "corJson/CorJson.h"                          // CorJson
#include "corJson/corJsonCreate.h"                    // corJsonCreate
#include "corJson/corJsonParse.h"                     // corJsonParse
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "corBridge/BridgeDriver.h"                   // BridgeDriver, BridgeMessage
#include "corBridge/BridgeBroker.h"                   // BridgeBroker, BRIDGE_*



// -----------------------------------------------------------------------------
//
// Settings - what a producer is made of; two notifications with the same ones share it
//
typedef struct Settings
{
  const char*  servers;       // bootstrap.servers: host[:port][,host[:port]]*
  const char*  user;          // "" for none, as the three below
  const char*  password;
  const char*  mechanism;
  const char*  protocol;
  bool         tlsInsecure;
} Settings;



// -----------------------------------------------------------------------------
//
// Producer - a librdkafka producer and the thread that serves its delivery reports
//
// One that has delivered rides out an outage: its messages are tried again until message.timeout.ms. One that never
// has fails its messages when no server of its list can be used (down, see onStats) - about a second, so a server that is
// not there, or refuses the credentials, does not hold up the other notifications for long. A producer that failed is
// dropped: the next notification makes a new one.
//
typedef struct Producer
{
  struct Producer*  next;
  char*             key;      // its Settings, as one string
  rd_kafka_t*       rk;
  pthread_t         thread;
  bool              stop;     // atomic
  bool              delivered; // atomic: a message of it has been acknowledged
  long long         downSince; // ms: when all servers were down for the first time (onStats only)
  bool              down;     // atomic: every server tried, none usable
  bool              dropped;  // out of the list: the last user closes it (producerMutex)
  char              error[256]; // librdkafka's last error but "all brokers down" (producerMutex)
  int               users;    // notifications on it now (producerMutex)
  time_t            usedAt;   // the last one (producerMutex)
} Producer;

static Producer*       producers     = NULL;
static pthread_mutex_t producerMutex = PTHREAD_MUTEX_INITIALIZER;
static int             notifying     = 0;             // notifications on their way (producerMutex)
static bool            closing       = false;         // the broker is stopping: no more of them (producerMutex)
static pthread_cond_t  lastOneDone   = PTHREAD_COND_INITIALIZER;



// -----------------------------------------------------------------------------
//
// Delivery - a notification waiting for its delivery report
//
typedef struct Delivery
{
  pthread_mutex_t      mutex;
  pthread_cond_t       cond;
  bool                 done;
  rd_kafka_resp_err_t  err;
} Delivery;



// -----------------------------------------------------------------------------
//
// onDelivery - librdkafka's report of one message, on its producer's thread
//
static void onDelivery(rd_kafka_t* rk, const rd_kafka_message_t* messageP, void* opaque)
{
  Delivery* deliveryP = (Delivery*) messageP->_private;

  (void) rk;

  if (messageP->err == RD_KAFKA_RESP_ERR_NO_ERROR)
  {
    __atomic_store_n(&((Producer*) opaque)->delivered, true, __ATOMIC_RELEASE);
    __atomic_store_n(&((Producer*) opaque)->down, false, __ATOMIC_RELEASE);
  }

  pthread_mutex_lock(&deliveryP->mutex);
  deliveryP->err  = messageP->err;
  deliveryP->done = true;
  pthread_cond_signal(&deliveryP->cond);
  pthread_mutex_unlock(&deliveryP->mutex);
}



// -----------------------------------------------------------------------------
//
// onLog - librdkafka's own log lines
//
static void onLog(const rd_kafka_t* rk, int level, const char* facility, const char* text)
{
  (void) rk;

  if (level <= 4)                                     // syslog's: warning and worse
    COR_W("kafka: %s: %s", facility, text);
}



// -----------------------------------------------------------------------------
//
// onError - why a server is not usable: no connection, the credentials or the certificate refused. That all of them are
// down (RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN) is not a reason, and not taken as the news that they are either: how often it is
// said depends on the version - 2.3.0 once, 2.13.0 after each attempt, 2.16.0 once or thousands of times a second. See onStats.
//
static void onError(rd_kafka_t* rk, int err, const char* reason, void* opaque)
{
  Producer* pP = (Producer*) opaque;

  (void) rk;

  if (err == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN)
    return;

  pthread_mutex_lock(&producerMutex);
  snprintf(pP->error, sizeof(pP->error), "%s", reason);
  pthread_mutex_unlock(&producerMutex);
}



// -----------------------------------------------------------------------------
//
// serversDown - is every server down? From librdkafka's statistics: a server is down when it has been tried at least
// 'attempts' times and is waiting for its next attempt. One that is connecting, or in the handshake, may still be usable
//
static bool serversDown(CorNode* brokersP, int attempts)
{
  int servers = 0;

  if ((brokersP == NULL) || (brokersP->type != CorObject))
    return false;

  for (CorNode* serverP = brokersP->value.head; serverP != NULL; serverP = serverP->next)
  {
    CorNode* sourceP   = corTreeLookup(serverP, "source");
    CorNode* stateP    = corTreeLookup(serverP, "state");
    CorNode* connectsP = corTreeLookup(serverP, "connects");

    if ((sourceP == NULL) || (sourceP->type != CorString) || (stateP == NULL) || (stateP->type != CorString) || (connectsP == NULL) || (connectsP->type != CorInt))
      return false;

    if ((strcmp(sourceP->value.s, "configured") != 0) && (strcmp(sourceP->value.s, "learned") != 0))
      continue;                                       // librdkafka's own: "internal", "logical"

    if (connectsP->value.i < attempts)
      return false;

    if ((strcmp(stateP->value.s, "DOWN") != 0) && (strcmp(stateP->value.s, "INIT") != 0) && (strcmp(stateP->value.s, "TRY_CONNECT") != 0))
      return false;

    ++servers;
  }

  return servers > 0;
}



// -----------------------------------------------------------------------------
//
// onStats - librdkafka's statistics, four times a second, on the producer's thread: whether the producer is down
//
// Down is: every server tried and failed, and half a second later still - after another attempt, as a host may have more
// addresses than the one just tried, and the next attempt takes the next one. Of no interest once a message is delivered.
//
static int onStats(rd_kafka_t* rk, char* json, size_t jsonLen, void* opaque)
{
  Producer* pP = (Producer*) opaque;

  (void) rk;
  (void) jsonLen;

  if (__atomic_load_n(&pP->delivered, __ATOMIC_ACQUIRE) || __atomic_load_n(&pP->down, __ATOMIC_ACQUIRE))
    return 0;

  CorAlloc        ka;
  CorJson         cj;
  char            buf[8192];
  struct timespec now;

  corAllocBufferInit(&ka, buf, sizeof(buf), 8192, NULL, "kafka statistics");
  corJsonCreate(&cj, &ka);

  CorNode* statsP   = corJsonParse(&cj, json);        // the parser writes in its input: ours until we return
  CorNode* brokersP = (statsP != NULL) ? corTreeLookup(statsP, "brokers") : NULL;

  clock_gettime(CLOCK_MONOTONIC, &now);

  long long nowMs = now.tv_sec * 1000LL + now.tv_nsec / 1000000;

  if (serversDown(brokersP, 1) == false)
    pP->downSince = 0;
  else if (pP->downSince == 0)
    pP->downSince = nowMs;
  else if ((nowMs - pP->downSince >= 500) && serversDown(brokersP, 2))
    __atomic_store_n(&pP->down, true, __ATOMIC_RELEASE);

  corAllocBufferReset(&ka, false);

  return 0;                                           // 0: librdkafka frees the JSON
}



// -----------------------------------------------------------------------------
//
// producerServe - the producer's thread: its delivery reports, and the messages of one that is down before it has ever
//                 delivered, failed (purged: each gets its report)
//
static void* producerServe(void* arg)
{
  Producer* pP = (Producer*) arg;

  while (__atomic_load_n(&pP->stop, __ATOMIC_ACQUIRE) == false)
  {
    rd_kafka_poll(pP->rk, 100);

    if (__atomic_load_n(&pP->down, __ATOMIC_ACQUIRE) && (__atomic_load_n(&pP->delivered, __ATOMIC_ACQUIRE) == false))
      rd_kafka_purge(pP->rk, RD_KAFKA_PURGE_F_QUEUE | RD_KAFKA_PURGE_F_INFLIGHT);
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// producerClose - the producer down; nobody uses it, so every message of it has had its report
//
static void producerClose(Producer* pP)
{
  __atomic_store_n(&pP->stop, true, __ATOMIC_RELEASE);
  pthread_join(pP->thread, NULL);
  rd_kafka_destroy(pP->rk);
  free(pP->key);
  free(pP);
}



// -----------------------------------------------------------------------------
//
// producerCreate - NULL, with why, when librdkafka refuses the settings; it connects by itself, in the background
//
static Producer* producerCreate(const char* key, const Settings* sP, char* why, int whySize)
{
  rd_kafka_conf_t* confP = rd_kafka_conf_new();

  struct { const char* name; const char* value; } confV[] =
  {
    { "bootstrap.servers",                    sP->servers   },
    { "client.id",                            "coraine"     },
    { "enable.idempotence",                   "true"        },   // acks=all, no duplicate and no reordering by a retry
    { "linger.ms",                            "0"           },   // a notification does not wait for the next one
    { "message.timeout.ms",                   "10000"       },
    { "socket.keepalive.enable",              "true"        },
    { "statistics.interval.ms",               "250"         },   // onStats: are the servers down
    { "enable.sparse.connections",            "false"       },   // every server at once, not one at a time: a dead one in the list costs nothing
    { "security.protocol",                    sP->protocol  },
    { "sasl.mechanisms",                      sP->mechanism },
    { "sasl.username",                        sP->user      },
    { "sasl.password",                        sP->password  },
    { "enable.ssl.certificate.verification",  (sP->tlsInsecure == true) ? "false" : "" }
  };

  for (unsigned int ix = 0; ix < sizeof(confV) / sizeof(confV[0]); ix++)
  {
    if ((confV[ix].value[0] != 0) && (rd_kafka_conf_set(confP, confV[ix].name, confV[ix].value, why, whySize) != RD_KAFKA_CONF_OK))
    {
      rd_kafka_conf_destroy(confP);
      return NULL;
    }
  }

  //
  // With all servers down, librdkafka 2.16.0 starts over with the list again and again, without a pause: more than a core. No
  // need for it: a producer that fails is dropped, and the next one starts with the list. An older version (2.3.0) does not
  // know the setting - and does not do it
  //
  rd_kafka_conf_set(confP, "metadata.recovery.strategy", "none", NULL, 0);

  rd_kafka_conf_set_dr_msg_cb(confP, onDelivery);
  rd_kafka_conf_set_log_cb(confP, onLog);
  rd_kafka_conf_set_error_cb(confP, onError);
  rd_kafka_conf_set_stats_cb(confP, onStats);

  Producer* pP = (Producer*) calloc(1, sizeof(Producer));

  if ((pP == NULL) || ((pP->key = strdup(key)) == NULL))
  {
    snprintf(why, whySize, "out of memory");
    if (pP != NULL) free(pP);
    rd_kafka_conf_destroy(confP);
    return NULL;
  }

  rd_kafka_conf_set_opaque(confP, pP);
  pP->rk = rd_kafka_new(RD_KAFKA_PRODUCER, confP, why, whySize);     // the configuration is the producer's now

  if (pP->rk == NULL)
  {
    rd_kafka_conf_destroy(confP);
    free(pP->key);
    free(pP);
    return NULL;
  }

  if (pthread_create(&pP->thread, NULL, producerServe, pP) != 0)
  {
    snprintf(why, whySize, "cannot create the producer's thread");
    rd_kafka_destroy(pP->rk);
    free(pP->key);
    free(pP);
    return NULL;
  }

  return pP;
}



// -----------------------------------------------------------------------------
//
// producerTake - the producer for these settings, made if there is none; producerGive when the notification is done
//
// A new one is the occasion to close those nothing has used for ten minutes. One with a fatal error - the idempotent
// producer's: a gap in its sequence, say - delivers nothing any more, and is replaced.
//
static Producer* producerTake(const Settings* sP, char* why, int whySize)
{
  char   key[2048];
  time_t now = time(NULL);
  int    len = snprintf(key, sizeof(key), "%s\n%s\n%s\n%s\n%s\n%d", sP->servers, sP->user, sP->password, sP->mechanism, sP->protocol, sP->tlsInsecure);

  if (len >= (int) sizeof(key))
  {
    snprintf(why, whySize, "the servers and credentials are too long");
    return NULL;
  }

  Producer* idle = NULL;

  pthread_mutex_lock(&producerMutex);

  if (closing == true)
  {
    pthread_mutex_unlock(&producerMutex);
    snprintf(why, whySize, "the broker is stopping");
    return NULL;
  }

  Producer** foundPP = &producers;
  while ((*foundPP != NULL) && (strcmp((*foundPP)->key, key) != 0))
    foundPP = &(*foundPP)->next;

  Producer* pP = *foundPP;

  if ((pP != NULL) && (rd_kafka_fatal_error(pP->rk, NULL, 0) != RD_KAFKA_RESP_ERR_NO_ERROR))
  {
    *foundPP    = pP->next;
    pP->dropped = true;                               // the last notification on it closes it ...

    if (pP->users == 0)                               // ... or we do
    {
      pP->next = idle;
      idle     = pP;
    }
    pP = NULL;
  }

  if (pP == NULL)
  {
    for (Producer** pPP = &producers; *pPP != NULL; )
    {
      Producer* oldP = *pPP;

      if ((oldP->users == 0) && (now - oldP->usedAt > 600))
      {
        *pPP       = oldP->next;
        oldP->next = idle;
        idle       = oldP;
      }
      else
        pPP = &oldP->next;
    }

    pP = producerCreate(key, sP, why, whySize);

    if (pP != NULL)
    {
      pP->next  = producers;
      producers = pP;
    }
  }

  if (pP != NULL)
  {
    pP->users  += 1;
    pP->usedAt  = now;
    notifying  += 1;
  }

  pthread_mutex_unlock(&producerMutex);

  while (idle != NULL)                                // outside the lock: a close waits for librdkafka's threads
  {
    Producer* nextP = idle->next;

    producerClose(idle);
    idle = nextP;
  }

  return pP;
}

//
// producerGive - the notification is done; error: room for why, when it failed
//
static void producerGive(Producer* pP, rd_kafka_resp_err_t err, char* error, int errorSize)
{
  bool noServer = (err == RD_KAFKA_RESP_ERR__MSG_TIMED_OUT) || (err == RD_KAFKA_RESP_ERR__PURGE_QUEUE) || (err == RD_KAFKA_RESP_ERR__PURGE_INFLIGHT);

  pthread_mutex_lock(&producerMutex);

  if (((noServer == true) || (err == RD_KAFKA_RESP_ERR__FATAL)) && (pP->error[0] != 0))
    snprintf(error, errorSize, "%s", pP->error);
  else if ((err == RD_KAFKA_RESP_ERR__PURGE_QUEUE) || (err == RD_KAFKA_RESP_ERR__PURGE_INFLIGHT))
    snprintf(error, errorSize, "no server can be used: it closes the connection before Kafka's handshake is done (is Kafka-Security-Protocol the server's?)");
  else
    snprintf(error, errorSize, "%s", rd_kafka_err2str(err));

  if ((noServer == true) && (pP->dropped == false))
  {
    Producer** pPP = &producers;

    while (*pPP != pP)
      pPP = &(*pPP)->next;

    *pPP        = pP->next;
    pP->dropped = true;
  }

  pP->users  -= 1;
  pP->usedAt  = time(NULL);

  bool close = (pP->dropped == true) && (pP->users == 0);

  pthread_mutex_unlock(&producerMutex);

  if (close == true)
    producerClose(pP);

  pthread_mutex_lock(&producerMutex);
  notifying -= 1;
  if (notifying == 0)
    pthread_cond_signal(&lastOneDone);
  pthread_mutex_unlock(&producerMutex);
}



// -----------------------------------------------------------------------------
//
// infoSettings - notifierInfo's settings; the broker checked them when the Subscription was made
//
static void infoSettings(CorNode* arrayP, Settings* sP)
{
  for (CorNode* pairP = ((arrayP != NULL) && (arrayP->type == CorArray)) ? arrayP->value.head : NULL; pairP != NULL; pairP = pairP->next)
  {
    CorNode* keyP = corTreeLookup(pairP, "key");
    CorNode* valP = corTreeLookup(pairP, "value");

    if ((keyP == NULL) || (keyP->type != CorString) || (valP == NULL) || (valP->type != CorString))
      continue;

    if      (strcasecmp(keyP->value.s, "Kafka-User")              == 0) sP->user      = valP->value.s;
    else if (strcasecmp(keyP->value.s, "Kafka-Password")          == 0) sP->password  = valP->value.s;
    else if (strcasecmp(keyP->value.s, "Kafka-SASL-Mechanism")    == 0) sP->mechanism = valP->value.s;
    else if (strcasecmp(keyP->value.s, "Kafka-Security-Protocol") == 0) sP->protocol  = valP->value.s;
  }

  if ((sP->protocol[0] == 0) && (sP->user[0] != 0))
    sP->protocol = "SASL_SSL";
}



// -----------------------------------------------------------------------------
//
// headersBuild - the message's headers, from a JSON object of strings; NULL: none
//
static rd_kafka_headers_t* headersBuild(CorNode* objectP)
{
  if ((objectP == NULL) || (objectP->type != CorObject) || (objectP->value.head == NULL))
    return NULL;

  rd_kafka_headers_t* headersP = rd_kafka_headers_new(8);

  for (CorNode* hP = objectP->value.head; hP != NULL; hP = hP->next)
  {
    if (hP->type == CorString)
      rd_kafka_header_add(headersP, hP->name, -1, hP->value.s, -1);
  }

  return headersP;
}



// -----------------------------------------------------------------------------
//
// publish - one message, until its delivery report is here
//
static rd_kafka_resp_err_t publish(Producer* pP, const char* topic, const BridgeMessage* messageP, rd_kafka_headers_t* headersP)
{
  Delivery delivery;

  pthread_mutex_init(&delivery.mutex, NULL);
  pthread_cond_init(&delivery.cond, NULL);
  delivery.done = false;
  delivery.err  = RD_KAFKA_RESP_ERR_NO_ERROR;

  rd_kafka_vu_t vuV[8];
  int           vuN = 0;

  vuV[vuN].vtype       = RD_KAFKA_VTYPE_TOPIC;
  vuV[vuN++].u.cstr    = topic;
  vuV[vuN].vtype       = RD_KAFKA_VTYPE_VALUE;
  vuV[vuN].u.mem.ptr   = (void*) messageP->payload;
  vuV[vuN++].u.mem.size = strlen(messageP->payload);
  vuV[vuN].vtype       = RD_KAFKA_VTYPE_OPAQUE;       // the payload is not copied: it is the caller's until the report
  vuV[vuN++].u.ptr     = &delivery;

  if (messageP->key != NULL)
  {
    vuV[vuN].vtype        = RD_KAFKA_VTYPE_KEY;
    vuV[vuN].u.mem.ptr    = (void*) messageP->key;
    vuV[vuN++].u.mem.size = strlen(messageP->key);
  }

  if (headersP != NULL)
  {
    vuV[vuN].vtype       = RD_KAFKA_VTYPE_HEADERS;
    vuV[vuN++].u.headers = headersP;
  }

  rd_kafka_error_t*   errorP = rd_kafka_produceva(pP->rk, vuV, vuN);
  rd_kafka_resp_err_t err    = RD_KAFKA_RESP_ERR_NO_ERROR;

  if (errorP != NULL)                                 // not queued: no report will come, and the headers are still ours
  {
    err = rd_kafka_error_code(errorP);
    rd_kafka_error_destroy(errorP);

    if (headersP != NULL)
      rd_kafka_headers_destroy(headersP);
  }
  else
  {
    pthread_mutex_lock(&delivery.mutex);
    while (delivery.done == false)                    // message.timeout.ms: a report always comes
      pthread_cond_wait(&delivery.cond, &delivery.mutex);
    pthread_mutex_unlock(&delivery.mutex);

    err = delivery.err;
  }

  pthread_cond_destroy(&delivery.cond);
  pthread_mutex_destroy(&delivery.mutex);

  return err;
}



// -----------------------------------------------------------------------------
//
// kafkaNotifyMessage - publish one notification; returns when it is acknowledged, or has failed
//
static int kafkaNotifyMessage(const BridgeMessage* messageP)
{
  if (strncmp(messageP->url, "kafka://", 8) != 0)
    return BRIDGE_BAD_INPUT;

  char* servers = strdup(&messageP->url[8]);

  if (servers == NULL)
  {
    COR_E("kafka: out of memory");
    return BRIDGE_ERR;
  }

  char* topic = strchr(servers, '/');

  if ((topic == NULL) || (topic == servers) || (topic[1] == 0))
  {
    free(servers);
    return BRIDGE_BAD_INPUT;
  }

  *topic = 0;
  ++topic;

  CorAlloc ka;
  CorJson  cj;
  char     buf[4096];
  char*    info    = (messageP->info    != NULL) ? strdup(messageP->info)    : NULL;     // the parser writes in its input
  char*    headers = (messageP->headers != NULL) ? strdup(messageP->headers) : NULL;

  corAllocBufferInit(&ka, buf, sizeof(buf), 4096, NULL, "kafka notification");
  corJsonCreate(&cj, &ka);

  Settings  settings = { servers, "", "", "", "", messageP->tlsInsecure };
  char      why[512];
  int       r = BRIDGE_ERR;

  CorNode*  infoP    = (info    != NULL) ? corJsonParse(&cj, info)    : NULL;
  CorNode*  headersP = (headers != NULL) ? corJsonParse(&cj, headers) : NULL;
  Producer* pP       = NULL;

  //
  // Not sent without its credentials, or its headers: the first would fail as "refused", the second be taken for whole
  //
  if (((messageP->info != NULL) && (infoP == NULL)) || ((messageP->headers != NULL) && (headersP == NULL)))
    snprintf(why, sizeof(why), "no memory for its notifierInfo and headers, or they are not JSON");
  else
  {
    infoSettings(infoP, &settings);
    pP = producerTake(&settings, why, sizeof(why));
  }

  if (pP == NULL)
    COR_W("kafka: a notification to topic '%s' of %s not sent: %s", topic, servers, why);
  else
  {
    rd_kafka_resp_err_t err = publish(pP, topic, messageP, headersBuild(headersP));

    producerGive(pP, err, why, sizeof(why));

    if (err == RD_KAFKA_RESP_ERR_NO_ERROR)
      r = BRIDGE_OK;
    else
      COR_W("kafka: a notification to topic '%s' of %s failed: %s", topic, servers, why);
  }

  corAllocBufferReset(&ka, false);
  if (info    != NULL) free(info);
  if (headers != NULL) free(headers);
  free(servers);

  return r;
}



// -----------------------------------------------------------------------------
//
// kafkaInit - nothing to configure: each Subscription carries its own servers
//
static int kafkaInit(const char* configFile, const BridgeBroker* brokerP)
{
  (void) configFile;

  if (brokerP->abiVersion < 18)
  {
    COR_E("kafka: this broker is older than the plugin (bridge ABI %d, 18 needed)", brokerP->abiVersion);
    return BRIDGE_ERR;
  }

  closing = false;
  return BRIDGE_OK;
}



// -----------------------------------------------------------------------------
//
// kafkaClose - the notifications on their way finished (message.timeout.ms: 10 s at most), then the producers closed
//
// The broker closes its bridges before the last of its threads that notify is down: the periodic subscriptions', and
// those of the bridges closed after this one.
//
static void kafkaClose(void)
{
  pthread_mutex_lock(&producerMutex);
  closing = true;
  while (notifying > 0)
    pthread_cond_wait(&lastOneDone, &producerMutex);

  Producer* pP = producers;
  producers = NULL;
  pthread_mutex_unlock(&producerMutex);

  while (pP != NULL)
  {
    Producer* nextP = pP->next;

    producerClose(pP);
    pP = nextP;
  }
}



// -----------------------------------------------------------------------------
//
// kafkaVersionInfo -
//
static const char* kafkaVersionInfo(void)
{
  static char info[64];

  snprintf(info, sizeof(info), "kafka 0.1.0 (librdkafka %s)", rd_kafka_version_str());
  return info;
}



// -----------------------------------------------------------------------------
//
// bridgeRegister - the one symbol the broker looks for
//
void bridgeRegister(BridgeDriver* driverP)
{
  driverP->alias       = "kafka";
  driverP->version     = "0.1.0";
  driverP->args        = NULL;
  driverP->init        = kafkaInit;
  driverP->close       = kafkaClose;
  driverP->versionInfo = kafkaVersionInfo;

  if (driverP->abiVersion >= 18)                      // the HOST's: it allocated this struct at its own size
  {
    driverP->notifySchemes = "kafka";
    driverP->notifyMessage = kafkaNotifyMessage;
  }

  driverP->abiVersion = BRIDGE_ABI_VERSION;
}
