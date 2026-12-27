#
# FILE            makefile
#
# AUTHOR          Ken Zangelin
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# corKafkaBridge is a PLUGIN - kafka.so, dlopen'd by the broker, linked by nothing - in a repo of its own, as every
# bridge: the broker's tree does not grow a library per protocol it can speak.
#
# librdkafka is its one dependency (Debian/Ubuntu: librdkafka-dev). RDKAFKA_DIR: a copy of it elsewhere (its include
# and lib directories).
#
PLUGIN        = kafka.so
CC            = gcc
#
# The directory the sibling repos live in - the parent, on a workstation
# (~/git/...) and on a CI runner (<workspace>/stack/...) alike.
#
COR_LIBS     ?= ..
PLUGIN_DIR   ?= /opt/seamware/plugins/bridge

INCLUDE       = -I$(COR_LIBS)
RDKAFKA_LIB   =
ifneq ($(RDKAFKA_DIR),)
INCLUDE      += -I$(RDKAFKA_DIR)/include
RDKAFKA_LIB   = -L$(RDKAFKA_DIR)/lib/x86_64-linux-gnu -Wl,-rpath,$(RDKAFKA_DIR)/lib/x86_64-linux-gnu
endif
CFLAGS        = -std=gnu11 -O2 -Wall -Werror -fPIC $(INCLUDE) -MMD -MP

#
# BUILD - debug (the default) or release, as every cor lib; corLibs passes it down.
# Traces (COR_T) are compiled in for a debug build only - see corLog.h.
#
BUILD        ?= debug

ifeq ($(BUILD),debug)
CFLAGS       += -DCOR_T_ON
endif

#
# The broker is linked rdynamic, so corLog, corAlloc, corJson and corTree
# resolve from the running process at dlopen. Only the transport library is
# linked here.
#
LIBS          = $(RDKAFKA_LIB) -lrdkafka -lpthread

SOURCES       = kafkaRegister.c
OBJS          = $(SOURCES:.c=.o)
DEPS          = $(SOURCES:.c=.d)

#
# Without librdkafka's headers there is no kafka.so, said once, and the build goes on: a bridge is optional, and
# corLibs builds every bridge whose clone is there.
#
HAVE_RDKAFKA := $(shell $(CC) $(INCLUDE) -include librdkafka/rdkafka.h -E -x c /dev/null > /dev/null 2>&1 && echo yes)

ifneq ($(HAVE_RDKAFKA),yes)
all install:
	@echo "corKafkaBridge: SKIPPED - librdkafka's headers are not installed (librdkafka-dev)"
else
all: $(PLUGIN)
endif

$(PLUGIN): $(OBJS)
	$(CC) -shared $(OBJS) -o $(PLUGIN) $(LIBS)

#
# The objects sit beside the sources, one flavour at a time: .flags holds the
# compile line they were built with, and a different one (BUILD=release after a
# debug build) rebuilds them instead of installing the other flavour's.
#
.flags: FORCE
	@echo '$(CFLAGS)' | cmp -s - $@ || echo '$(CFLAGS)' > $@

FORCE:

%.o: %.c .flags
	$(CC) $(CFLAGS) -c $< -o $@

#
# install - a NEW file, renamed over the installed one: never `cp` onto it. cp rewrites the file in
# place (the same inode), and a running broker has the plugin mapped (dlopen) - its code changes under
# the broker, which dies of SIGSEGV or SIGILL within seconds. The rename leaves a running broker the
# old file; its next start loads the new one.
#
ifeq ($(HAVE_RDKAFKA),yes)
install: all
	mkdir -p $(PLUGIN_DIR)
	cp -p $(PLUGIN) $(PLUGIN_DIR)/.$(PLUGIN).new && mv -f $(PLUGIN_DIR)/.$(PLUGIN).new $(PLUGIN_DIR)/$(PLUGIN)
endif

di: install
ci: clean install

#
# contract - does this still satisfy corBridge's BridgeDriver.h? The whole
# plugin is one file, so this is simply its compile.
#
contract:
	@$(CC) -std=gnu11 -Wall -Werror -fPIC -I$(COR_LIBS) -c kafkaRegister.c -o /tmp/corKafkaBridge-contract.o
	@rm -f /tmp/corKafkaBridge-contract.o
	@echo "corKafkaBridge: contract OK - BridgeDriver.h is still satisfied"

clean:
	rm -f *.o *.d *.so *~ .flags

-include $(DEPS)

.PHONY: all install di ci clean contract
