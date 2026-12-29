#ifndef TEST_MOCKS_H_
#define TEST_MOCKS_H_

//
// FILE            mocks.h
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The functions of the system, and of librdkafka, that a unit test can replace (corBase corUnitTest.h, COR_MOCK) - one line each, the makefile reads them
//
#include <pthread.h>                                  // pthread_t
#include <stdlib.h>                                   // size_t
#include <time.h>                                     // time_t, struct timespec

#include <librdkafka/rdkafka.h>                       // rd_kafka_*

#include "corBase/corUnitTest.h"                      // COR_MOCK

COR_MOCK(void*, calloc, (size_t n, size_t size), (n, size))
COR_MOCK(char*, strdup, (const char* s), (s))
COR_MOCK(time_t, time, (time_t* tP), (tP))
COR_MOCK(int, clock_gettime, (clockid_t clock, struct timespec* tsP), (clock, tsP))
COR_MOCK(int, pthread_create, (pthread_t* tidP, const pthread_attr_t* attrP, void* (*func)(void*), void* arg), (tidP, attrP, func, arg))
COR_MOCK(rd_kafka_t*, rd_kafka_new, (rd_kafka_type_t type, rd_kafka_conf_t* confP, char* why, size_t whySize), (type, confP, why, whySize))
COR_MOCK(void, rd_kafka_destroy, (rd_kafka_t* rk), (rk))
COR_MOCK(rd_kafka_conf_res_t, rd_kafka_conf_set, (rd_kafka_conf_t* confP, const char* name, const char* value, char* why, size_t whySize), (confP, name, value, why, whySize))
COR_MOCK(void, rd_kafka_conf_set_opaque, (rd_kafka_conf_t* confP, void* opaque), (confP, opaque))
COR_MOCK(void, rd_kafka_conf_set_stats_cb, (rd_kafka_conf_t* confP, int (*cb)(rd_kafka_t*, char*, size_t, void*)), (confP, cb))
COR_MOCK(void, rd_kafka_conf_set_dr_msg_cb, (rd_kafka_conf_t* confP, void (*cb)(rd_kafka_t*, const rd_kafka_message_t*, void*)), (confP, cb))
COR_MOCK(int, rd_kafka_poll, (rd_kafka_t* rk, int ms), (rk, ms))
COR_MOCK(rd_kafka_resp_err_t, rd_kafka_purge, (rd_kafka_t* rk, int flags), (rk, flags))
COR_MOCK(rd_kafka_error_t*, rd_kafka_produceva, (rd_kafka_t* rk, const rd_kafka_vu_t* vuV, size_t vus), (rk, vuV, vus))
COR_MOCK(rd_kafka_resp_err_t, rd_kafka_fatal_error, (rd_kafka_t* rk, char* why, size_t whySize), (rk, why, whySize))

#endif  // TEST_MOCKS_H_
