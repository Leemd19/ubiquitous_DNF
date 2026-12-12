# QNX Neutrino RTOS 8.0 (x86_64) Makefile
# Smart IAQ & Ventilation Control System (SIL)

CC       := qcc -Vgcc_ntox86_64
CFLAGS   := -Wall -Wextra -std=gnu11 -O2 -g -Iinclude
LDFLAGS  :=
LDLIBS   := -lm

BUILD_DIR := build
BIN_DIR   := bin

# Process 1: sensor_node (auto-includes team modules as members add them)
SENSOR_SRCS := $(wildcard src/sensor_node/*.c)
SENSOR_OBJS := $(patsubst src/sensor_node/%.c,$(BUILD_DIR)/sensor_node_%.o,$(SENSOR_SRCS))
SENSOR_BIN  := $(BIN_DIR)/sensor_node

# Process 2: ipc_security_broker (Alfred)
BROKER_SRCS := $(wildcard src/broker/*.c)
BROKER_BIN  := $(BIN_DIR)/ipc_security_broker

# Process 3: telemetry_client (Lee)
CLIENT_SRCS := $(wildcard src/client/*.c)
CLIENT_BIN  := $(BIN_DIR)/telemetry_client

ifneq ($(wildcard src/sensor_node/main.c),)
TARGETS := $(SENSOR_BIN)
else
TARGETS := $(SENSOR_OBJS)
endif
ifneq ($(strip $(BROKER_SRCS)),)
TARGETS += $(BROKER_BIN)
endif
ifneq ($(strip $(CLIENT_SRCS)),)
TARGETS += $(CLIENT_BIN)
endif

.PHONY: all clean sensor_node broker client dirs

all: dirs $(TARGETS)

dirs:
	@mkdir -p $(BUILD_DIR) $(BIN_DIR) logs traces

sensor_node: dirs $(SENSOR_BIN)

$(BUILD_DIR)/sensor_node_%.o: src/sensor_node/%.c include/iaq_protocol.h include/sensor_node_ctx.h
	$(CC) $(CFLAGS) -c $< -o $@

$(SENSOR_BIN): $(SENSOR_OBJS)
	$(CC) $(CFLAGS) $(LDFLAGS) $^ -o $@ $(LDLIBS)

broker: dirs $(BROKER_BIN)

$(BROKER_BIN): $(BROKER_SRCS) include/iaq_protocol.h
	$(CC) $(CFLAGS) $(LDFLAGS) $(BROKER_SRCS) -o $@ $(LDLIBS)

client: dirs $(CLIENT_BIN)

$(CLIENT_BIN): $(CLIENT_SRCS) include/iaq_protocol.h
	$(CC) $(CFLAGS) $(LDFLAGS) $(CLIENT_SRCS) -o $@ $(LDLIBS) -lsocket

clean:
	rm -rf $(BUILD_DIR) $(BIN_DIR)
