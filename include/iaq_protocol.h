#ifndef IAQ_PROTOCOL_H
#define IAQ_PROTOCOL_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* =========================================================================
 * QNX Named IPC Channel & Simulated Security Constants
 * ========================================================================= */
#define IAQ_BROKER_NAME         "iaq_security_broker"
#define IAQ_AUTH_TOKEN          0x514E5838U /* "QNX8" simulated access token */

/* =========================================================================
 * Message Types (iaq_packet_t.msg_type)
 * ========================================================================= */
enum iaq_msg_type {
    MSG_IAQ_SUBMIT       = 1,
    MSG_IAQ_FETCH        = 2,
    MSG_SUBSCRIBE_EVENT  = 3,
    MSG_SET_MODE         = 4
};

/* =========================================================================
 * QNX Pulse Codes
 * ========================================================================= */
enum iaq_pulse_code {
    IAQ_PULSE_SENSOR_TIMER   = 1,
    IAQ_PULSE_WATCHDOG_TIMER = 2,
    IAQ_PULSE_ANOMALY_EVENT  = 3,
    IAQ_PULSE_CLIENT_WAKEUP  = 4
};

/* =========================================================================
 * Broker Reply Status Codes
 * ========================================================================= */
enum iaq_status_code {
    STATUS_OK         = 0,
    STATUS_ERR_AUTH   = 1,
    STATUS_ERR_CRC    = 2,
    STATUS_ERR_REPLAY = 3,
    STATUS_ERR_EMPTY  = 4,
    STATUS_ERR_PARAM  = 5
};

/* =========================================================================
 * Packet Bitmask Flags (iaq_packet_t.flags)
 * ========================================================================= */
#define IAQ_FLAG_CO2_ALERT      (1U << 0)
#define IAQ_FLAG_PM25_ALERT     (1U << 1)
#define IAQ_FLAG_COMFORT_FAN    (1U << 2)
#define IAQ_FLAG_BASELINE       (1U << 3)

/* =========================================================================
 * Environmental Safety & Comfort Thresholds (REQUIREMENTS.md §1.2, §3.2)
 * ========================================================================= */
#define IAQ_CO2_ALERT_PPM           1000.0f
#define IAQ_CO2_CLEAR_PPM           900.0f
#define IAQ_PM25_ALERT_UGM3         35.0f
#define IAQ_PM25_CLEAR_UGM3         30.0f
#define IAQ_HUMIDITY_COMFORT_PCT    70.0f
#define IAQ_TEMP_COMFORT_C          30.0f
#define IAQ_HYSTERESIS_CLEAR_COUNT  3

/* =========================================================================
 * Real-Time Scheduling & Timing Constants (REQUIREMENTS.md §4.1)
 * ========================================================================= */
#define IAQ_PRIO_ACTUATOR       24  /* tau_1: Hard RT actuator_ctrl_thr    */
#define IAQ_PRIO_WATCHDOG       22  /* tau_2: Hard RT watchdog_thr         */
#define IAQ_PRIO_BROKER         20  /* tau_3: Firm RT ipc_security_broker  */
#define IAQ_PRIO_CO2            16  /* tau_4: Firm RT co2_sensor_thr       */
#define IAQ_PRIO_PM25           15  /* tau_5: Firm RT pm25_sensor_thr      */
#define IAQ_PRIO_TEMP_HUM       14  /* tau_6: Soft RT temp_hum_sensor_thr  */
#define IAQ_PRIO_LOCAL_DRAIN    10  /* tau_7: Soft RT local_drain_thr      */
#define IAQ_PRIO_TELEMETRY      8   /* tau_8: Best-Effort telemetry_client */

#define IAQ_ACTUATOR_DEADLINE_US    10000U  /* D_1 <= 10.0 ms (10,000 us) */
#define IAQ_ACTUATOR_DEADLINE_NS    10000000ULL
#define IAQ_ACTUATOR_WAIT_MS        100U    /* timedwait <= 100 ms        */
#define IAQ_WATCHDOG_PERIOD_MS      200U    /* T_2 = 200 ms               */
#define IAQ_WATCHDOG_MAX_MISSES     2U      /* 2 intervals = 400 ms       */
#define IAQ_RING_BUFFER_CAPACITY    32U     /* >= 32 slots                */

/* =========================================================================
 * Actuator & Alarm States
 * ========================================================================= */
typedef enum {
    HVAC_OFF           = 0,
    HVAC_COMFORT_LOW   = 1,
    HVAC_MEDIUM        = 2,
    HVAC_EMERGENCY_MAX = 3,
    HVAC_FAILSAFE_ON   = 4
} hvac_mode_t;

typedef enum {
    ALARM_OFF = 0,
    ALARM_ON  = 1
} alarm_state_t;

/* =========================================================================
 * Shared IAQ Telemetry Packet (48 bytes, explicit alignment, no padding)
 * Producers MUST memset(&pkt, 0, sizeof(pkt)) before populating & CRC-32.
 * ========================================================================= */
typedef struct {
    uint64_t timestamp_ns;    /* CLOCK_MONOTONIC timestamp (ns) */
    uint64_t trigger_cycles;  /* ClockCycles() captured at breach detection */
    uint32_t seq_num;         /* Monotonically increasing packet sequence number */
    float    co2_ppm;         /* Filtered CO2 (ppm) */
    float    pm25_ugm3;       /* Filtered PM2.5 (ug/m3) */
    float    temp_c;          /* Filtered Temperature (C) */
    float    humidity_pct;    /* Filtered Humidity (%) */
    uint32_t auth_token;      /* Simulated authentication token */
    uint16_t msg_type;        /* MSG_IAQ_SUBMIT, MSG_IAQ_FETCH, MSG_SUBSCRIBE_EVENT, MSG_SET_MODE */
    uint16_t flags;           /* Bit0: CO2_ALERT, Bit1: PM25_ALERT, Bit2: COMFORT_FAN, Bit3: BASELINE */
    uint32_t crc32;           /* CRC-32 computed by producer over offset 0..offsetof(crc32)-1 */
} iaq_packet_t;

_Static_assert(sizeof(iaq_packet_t) == 48, "iaq_packet_t size/padding mismatch");
_Static_assert(offsetof(iaq_packet_t, crc32) == 44, "crc32 offset mismatch");

/* =========================================================================
 * Standard IEEE 802.3 CRC-32 Helper (shared by producer & broker)
 * ========================================================================= */
static inline uint32_t iaq_crc32_compute(const void *data, size_t len) {
    const uint8_t *bytes = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) {
        crc ^= (uint32_t)bytes[i];
        for (int bit = 0; bit < 8; ++bit) {
            uint32_t mask = -(crc & 1U);
            crc = (crc >> 1) ^ (0xEDB88320U & mask);
        }
    }
    return ~crc;
}

static inline uint32_t iaq_packet_crc32(const iaq_packet_t *pkt) {
    return iaq_crc32_compute(pkt, offsetof(iaq_packet_t, crc32));
}

/* =========================================================================
 * Telemetry Offloader & Broker IPC Extension Contracts (Additive — Lee)
 * ========================================================================= */
#define IAQ_UDP_DEFAULT_HOST    "192.168.56.1"
#define IAQ_UDP_DEFAULT_PORT    5555

/* Additional internal client timer/quit pulse codes (do not collide with 1..4) */
#define IAQ_PULSE_CLIENT_TIMER  5
#define IAQ_PULSE_CLIENT_QUIT   6

/* Broker reply envelope: latest_pkt sits at offset 0 so both 48-byte packet-only
 * replies and full counter-enriched replies remain binary-compatible. */
typedef struct {
    iaq_packet_t latest_pkt;        /* Offset 0..47: latest validated IAQ packet */
    uint32_t     status;            /* enum iaq_status_code */
    uint32_t     valid_count;       /* Validated packets accepted by broker */
    uint32_t     crc_fail_count;    /* Rejected due to CRC-32 mismatch (torn read) */
    uint32_t     auth_fail_count;   /* Rejected due to bad auth_token */
    uint32_t     replay_fail_count; /* Rejected due to duplicate/old seq_num */
    uint32_t     hvac_mode;         /* hvac_mode_t snapshot */
    uint32_t     alarm_state;       /* alarm_state_t snapshot */
    uint32_t     run_mode;          /* 0 = QNX_RESOLUTION, 1 = BASELINE */
    uint64_t     last_wcrt_ns;      /* Latest observed R_1 (ns), 0 if N/A */
    uint32_t     deadline_misses;   /* Cumulative R_1 > 10 ms deadline misses */
    uint32_t     reserved;          /* Explicit 8-byte alignment */
} iaq_broker_reply_t;

#ifdef __QNXNTO__
#include <sys/siginfo.h>

/* MSG_SUBSCRIBE_EVENT request: hdr sits at offset 0 (hdr.msg_type at offset 40) */
typedef struct {
    iaq_packet_t    hdr;
    struct sigevent event;
} iaq_subscribe_msg_t;
#endif /* __QNXNTO__ */

#ifdef __cplusplus
}
#endif

#endif /* IAQ_PROTOCOL_H */
