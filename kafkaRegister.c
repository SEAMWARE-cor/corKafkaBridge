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
// has fails its messages when no server of its list can be used (down, see onError) - about a second, so a server that is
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
  int               servers;  // how many the list has
  long long         downSince; // ms: when all of them were down for the first time (onError only)
  bool              down;     // atomic: every server tried, none usable
  bool              dropped;  // out of the list: the last user closes it (producerMutex)
  char              error[256]; // librdkafka's last error but "all brokers down" (producerMutex)
  int               users;    // notifications on it now (producerMutex)
  time_t            usedAt;   // the last one (producerMutex)
} Producer;

static Producer*       producers     = NULL;
static pthread_mutex_t producerMutex = PTHREAD_MUTEX_INITIALIZER;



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
// onError - the state of the connections, on the producer's thread. Why a server is not usable (no connection, the
// credentials or the certificate refused) comes first, one error per server; then, that all of them are down - never while
// one of them is connecting, and again after each new attempt.
//
// "All" are those librdkafka knows of so far: it takes the servers of the list one by one, and the first ones may have
// failed before it has the last ("1/1 brokers are down"). And a host may have more addresses than the one just tried: the
// next attempts take the others. So the producer is down when ALL of the list are, and still are half a second later.
// (An older librdkafka - 2.3.0 - says it once only: the message is then tried until message.timeout.ms.)
//
static void onError(rd_kafka_t* rk, int err, const char* reason, void* opaque)
{
  Producer* pP = (Producer*) opaque;

  (void) rk;

  if (err == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN)
  {
    int             known = 0;
    struct timespec now;

    if ((sscanf(reason, "%*d/%d", &known) != 1) || (known < pP->servers))
      return;

    clock_gettime(CLOCK_MONOTONIC, &now);

    long long nowMs = now.tv_sec * 1000LL + now.tv_nsec / 1000000;

    if (pP->downSince == 0)
      pP->downSince = nowMs;
    else if (nowMs - pP->downSince >= 500)
      __atomic_store_n(&pP->down, true, __ATOMIC_RELEASE);

    return;
  }

  pthread_mutex_lock(&producerMutex);
  snprintf(pP->error, sizeof(pP->error), "%s", reason);
  pthread_mutex_unlock(&producerMutex);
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

  rd_kafka_conf_set_dr_msg_cb(confP, onDelivery);
  rd_kafka_conf_set_log_cb(confP, onLog);
  rd_kafka_conf_set_error_cb(confP, onError);

  Producer* pP = (Producer*) calloc(1, sizeof(Producer));

  if ((pP == NULL) || ((pP->key = strdup(key)) == NULL))
  {
    snprintf(why, whySize, "out of memory");
    free(pP);
    rd_kafka_conf_destroy(confP);
    return NULL;
  }

  pP->servers = 1;
  for (const char* cP = sP->servers; *cP != 0; cP++)
  {
    if (*cP == ',')
      pP->servers += 1;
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
// A new one is the occasion to close those nothing has used for ten minutes.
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

  Producer* pP = producers;
  while ((pP != NULL) && (strcmp(pP->key, key) != 0))
    pP = pP->next;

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

  if ((noServer == true) && (pP->error[0] != 0))
    snprintf(error, errorSize, "%s", pP->error);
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
  char* topic   = (servers != NULL) ? strchr(servers, '/') : NULL;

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

  infoSettings((info != NULL) ? corJsonParse(&cj, info) : NULL, &settings);

  Producer* pP = producerTake(&settings, why, sizeof(why));

  if (pP == NULL)
    COR_W("kafka: no producer for %s: %s", servers, why);
  else
  {
    rd_kafka_resp_err_t err = publish(pP, topic, messageP, headersBuild((headers != NULL) ? corJsonParse(&cj, headers) : NULL));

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

  return BRIDGE_OK;
}



// -----------------------------------------------------------------------------
//
// kafkaClose -
//
static void kafkaClose(void)
{
  pthread_mutex_lock(&producerMutex);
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
