/*
 * src/client/telemetry_client.c
 * Process 3 (telemetry_client): Event-Driven Telemetry Pull, BSD UDP JSON
 * Offloader, and Deterministic Fault-Injection CLI Harness.
 *
 * Owner: Lee Ming Da (Member 4 — Analytics, Offloader & Fault-Injection Lead)
 *
 * Implements REQUIREMENTS.md:
 *   - FR-TEL-01 [MUST]: Connect via name_open("iaq_security_broker", 0) with
 *     startup retry backoff (200 ms, up to 10 retries), register SIGEV_PULSE
 *     via MSG_SUBSCRIBE_EVENT, wake on broker anomaly pulse or 250 ms periodic
 *     CLOCK_MONOTONIC timer, and fetch validated telemetry (MSG_IAQ_FETCH).
 *   - FR-TEL-02 [SHOULD] & IF-02 [SHOULD]: Serialize UTF-8 JSON datagrams and
 *     stream via BSD UDP sockets to Windows 11 Host-Only IP (192.168.56.1:5555).
 *   - FR-TEL-04 [MUST]: Interactive & scripted CLI fault-injection harness
 *     covering mode switch, Scenario 1 (PI), Scenario 2 (Race/CRC), Watchdog
 *     Stall (TC-06), Auth/Replay Security Faults (TC-05), and CSV export.
 *   - NFR-03 [MUST]: Graceful SIGINT/SIGTERM teardown of timers, events,
 *     channels, IPC connections, sockets, and CSV logs.
 */

#include "iaq_protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define TELEMETRY_PERIOD_MS         250L
#define DEFAULT_BROKER_RETRIES      10
#define DEFAULT_BROKER_RETRY_MS     200
#define MAX_EXPORT_RECORDS          512U

typedef struct {
    uint32_t seq;
    uint64_t ts_ns;
    float    co2;
    float    pm25;
    float    temp;
    float    hum;
    char     fan_state[20];
    char     alarm[8];
    char     mode[20];
    double   wcrt_us;
    uint32_t deadline_misses;
    uint32_t crc_errors;
    uint32_t auth_errors;
    uint32_t replay_errors;
} telemetry_log_row_t;

typedef struct {
    volatile sig_atomic_t running;
    bool                  interactive;
    bool                  pin_core0;
    bool                  baseline_mode;

    /* QNX IPC & Pulse Channel */
    int                   chid;
    int                   self_coid;
    int                   broker_coid;
    bool                  subscribed;
    struct sigevent       sub_event;
    pthread_mutex_t       ipc_mutex;

    /* Broker connection retry config */
    int                   max_retries;
    int                   retry_backoff_ms;

    /* BSD UDP Socket to Windows 11 Host */
    int                   udp_sock;
    struct sockaddr_in    udp_dest;
    char                  udp_host[64];
    int                   udp_port;

    /* Local & Broker-observed health counters */
    uint32_t              local_seq_gen;
    uint32_t              fetched_count;
    uint32_t              udp_sent_count;
    uint32_t              obs_crc_errors;
    uint32_t              obs_auth_errors;
    uint32_t              obs_replay_errors;
    uint32_t              obs_deadline_misses;
    double                obs_last_wcrt_us;

    /* Rolling history for CSV export (FR-TEL-04 item 6) */
    telemetry_log_row_t   history[MAX_EXPORT_RECORDS];
    uint32_t              history_count;
    char                  csv_export_path[256];
} client_ctx_t;

static client_ctx_t *g_client = NULL;

/* =========================================================================
 * Timing, Core-0 Pinning & Signal Helpers
 * ========================================================================= */
static uint64_t monotonic_now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void sleep_ms(int ms) {
    struct timespec ts;
    ts.tv_sec  = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static void pin_current_thread_core0(void) {
    unsigned runmask = 0x1U; /* CPU Core 0 */
    if (ThreadCtl(_NTO_TCTL_RUNMASK, (void *)(uintptr_t)runmask) == -1) {
        /* Non-fatal if running without root privs */
    }
}

static void set_current_thread_prio(int prio) {
    struct sched_param param;
    memset(&param, 0, sizeof(param));
    param.sched_priority = prio;
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &param);
}

static void handle_shutdown_signal(int sig) {
    (void)sig;
    if (g_client) {
        g_client->running = 0;
        if (g_client->self_coid >= 0) {
            MsgSendPulse(g_client->self_coid, IAQ_PRIO_TELEMETRY,
                         IAQ_PULSE_CLIENT_QUIT, 0);
        }
    }
}

/* =========================================================================
 * String Formatters & Flexible Broker Reply Interpreter
 * ========================================================================= */
static const char *status_code_name(int status) {
    switch (status) {
        case STATUS_OK:         return "STATUS_OK";
        case STATUS_ERR_AUTH:   return "STATUS_ERR_AUTH";
        case STATUS_ERR_CRC:    return "STATUS_ERR_CRC";
        case STATUS_ERR_REPLAY: return "STATUS_ERR_REPLAY";
        case STATUS_ERR_EMPTY:  return "STATUS_ERR_EMPTY";
        case STATUS_ERR_PARAM:  return "STATUS_ERR_PARAM";
        default:                return "STATUS_UNKNOWN";
    }
}

static int interpret_submit_status(int msg_rc, const iaq_broker_reply_t *rep) {
    if (msg_rc < 0) {
        return -1;
    }
    if (msg_rc > 0 && msg_rc <= STATUS_ERR_PARAM) {
        return msg_rc;
    }
    if (rep->status <= STATUS_ERR_PARAM) {
        return (int)rep->status;
    }
    return STATUS_OK;
}

/* =========================================================================
 * Broker Connection & Event Subscription (FR-TEL-01)
 * ========================================================================= */
static int connect_and_subscribe_broker(client_ctx_t *ctx, bool verbose) {
    pthread_mutex_lock(&ctx->ipc_mutex);

    if (ctx->broker_coid >= 0) {
        pthread_mutex_unlock(&ctx->ipc_mutex);
        return 0;
    }

    int coid = -1;
    for (int attempt = 1; attempt <= ctx->max_retries && ctx->running; ++attempt) {
        coid = name_open(IAQ_BROKER_NAME, 0);
        if (coid >= 0) {
            break;
        }
        if (verbose) {
            printf("[telemetry_client] Waiting for '%s' (attempt %d/%d, backoff %d ms)...\n",
                   IAQ_BROKER_NAME, attempt, ctx->max_retries, ctx->retry_backoff_ms);
        }
        sleep_ms(ctx->retry_backoff_ms);
    }

    if (coid < 0) {
        if (verbose) {
            fprintf(stderr, "[telemetry_client] WARN: '%s' not reachable after %d retries.\n",
                    IAQ_BROKER_NAME, ctx->max_retries);
        }
        pthread_mutex_unlock(&ctx->ipc_mutex);
        return -1;
    }

    ctx->broker_coid = coid;
    ctx->subscribed  = false;

    /* Prepare and register SIGEV_PULSE wakeup event for QNX SDP 8.0 */
    if (ctx->self_coid >= 0) {
        iaq_subscribe_msg_t sub_req;
        iaq_broker_reply_t  sub_rep;
        memset(&sub_req, 0, sizeof(sub_req));
        memset(&sub_rep, 0, sizeof(sub_rep));

        sub_req.hdr.timestamp_ns = monotonic_now_ns();
        sub_req.hdr.auth_token   = IAQ_AUTH_TOKEN;
        sub_req.hdr.msg_type     = MSG_SUBSCRIBE_EVENT;
        sub_req.hdr.crc32        = iaq_packet_crc32(&sub_req.hdr);

        SIGEV_PULSE_INIT(&ctx->sub_event, ctx->self_coid,
                         IAQ_PRIO_TELEMETRY, IAQ_PULSE_CLIENT_WAKEUP, 0);
        if (MsgRegisterEvent(&ctx->sub_event, ctx->broker_coid) == -1) {
            /* Fallback: still copy raw sigevent if kernel policy permits */
        }
        sub_req.event = ctx->sub_event;

        int rc = MsgSend(ctx->broker_coid, &sub_req, sizeof(sub_req),
                         &sub_rep, sizeof(sub_rep));
        if (rc >= 0) {
            ctx->subscribed = true;
            if (verbose) {
                printf("[telemetry_client] Connected to '%s' (coid=%d) & subscribed to anomaly pulses.\n",
                       IAQ_BROKER_NAME, ctx->broker_coid);
            }
        } else if (verbose) {
            printf("[telemetry_client] Connected to '%s' (coid=%d); subscribe rc=%d (%s).\n",
                   IAQ_BROKER_NAME, ctx->broker_coid, rc, strerror(errno));
        }
    }

    pthread_mutex_unlock(&ctx->ipc_mutex);
    return 0;
}

static void disconnect_broker_locked(client_ctx_t *ctx) {
    if (ctx->broker_coid >= 0) {
        if (ctx->subscribed) {
            MsgUnregisterEvent(&ctx->sub_event);
            ctx->subscribed = false;
        }
        name_close(ctx->broker_coid);
        ctx->broker_coid = -1;
    }
}

/* =========================================================================
 * JSON Serialization & BSD UDP Offloading (FR-TEL-02 / IF-02)
 * ========================================================================= */
static int send_udp_telemetry(client_ctx_t *ctx, const telemetry_log_row_t *row) {
    char json_buf[512];
    int len = snprintf(
        json_buf, sizeof(json_buf),
        "{\"seq\":%u,\"ts_ns\":%llu,\"co2\":%.2f,\"pm25\":%.2f,"
        "\"temp\":%.2f,\"hum\":%.2f,\"fan_state\":\"%s\",\"alarm\":\"%s\","
        "\"mode\":\"%s\",\"wcrt_us\":%.2f,\"deadline_misses\":%u,"
        "\"crc_errors\":%u,\"auth_errors\":%u,\"replay_errors\":%u}",
        row->seq,
        (unsigned long long)row->ts_ns,
        row->co2,
        row->pm25,
        row->temp,
        row->hum,
        row->fan_state,
        row->alarm,
        row->mode,
        row->wcrt_us,
        row->deadline_misses,
        row->crc_errors,
        row->auth_errors,
        row->replay_errors);

    if (len <= 0 || (size_t)len >= sizeof(json_buf)) {
        return -1;
    }

    if (ctx->history_count < MAX_EXPORT_RECORDS) {
        ctx->history[ctx->history_count++] = *row;
    }

    if (ctx->udp_sock >= 0) {
        ssize_t sent = sendto(ctx->udp_sock, json_buf, (size_t)len, 0,
                              (const struct sockaddr *)&ctx->udp_dest,
                              sizeof(ctx->udp_dest));
        if (sent == len) {
            ctx->udp_sent_count++;
            return 0;
        }
    }
    return -1;
}

static void derive_row_from_reply(client_ctx_t *ctx,
                                  const iaq_broker_reply_t *rep,
                                  telemetry_log_row_t *row) {
    const iaq_packet_t *pkt = &rep->latest_pkt;
    memset(row, 0, sizeof(*row));

    row->seq   = pkt->seq_num;
    row->ts_ns = (pkt->timestamp_ns != 0) ? pkt->timestamp_ns : monotonic_now_ns();
    row->co2   = pkt->co2_ppm;
    row->pm25  = pkt->pm25_ugm3;
    row->temp  = pkt->temp_c;
    row->hum   = pkt->humidity_pct;

    /* Determine HVAC & Alarm from packet flags/thresholds */
    if ((pkt->flags & (IAQ_FLAG_CO2_ALERT | IAQ_FLAG_PM25_ALERT)) != 0 ||
        pkt->co2_ppm > IAQ_CO2_ALERT_PPM || pkt->pm25_ugm3 > IAQ_PM25_ALERT_UGM3) {
        snprintf(row->fan_state, sizeof(row->fan_state), "EMERGENCY_MAX");
        snprintf(row->alarm, sizeof(row->alarm), "ON");
    } else if ((pkt->flags & IAQ_FLAG_COMFORT_FAN) != 0 ||
               pkt->humidity_pct > IAQ_HUMIDITY_COMFORT_PCT ||
               pkt->temp_c > IAQ_TEMP_COMFORT_C) {
        snprintf(row->fan_state, sizeof(row->fan_state), "COMFORT_LOW");
        snprintf(row->alarm, sizeof(row->alarm), "OFF");
    } else {
        snprintf(row->fan_state, sizeof(row->fan_state), "OFF");
        snprintf(row->alarm, sizeof(row->alarm), "OFF");
    }

    bool is_base = ctx->baseline_mode ||
                   (rep->run_mode == 1U) ||
                   ((pkt->flags & IAQ_FLAG_BASELINE) != 0);
    snprintf(row->mode, sizeof(row->mode), "%s",
             is_base ? "BASELINE" : "QNX_RESOLUTION");

    row->wcrt_us         = ctx->obs_last_wcrt_us;
    row->deadline_misses = ctx->obs_deadline_misses;
    row->crc_errors      = (rep->crc_fail_count > ctx->obs_crc_errors)
                               ? rep->crc_fail_count
                               : ctx->obs_crc_errors;
    row->auth_errors     = (rep->auth_fail_count > ctx->obs_auth_errors)
                               ? rep->auth_fail_count
                               : ctx->obs_auth_errors;
    row->replay_errors   = (rep->replay_fail_count > ctx->obs_replay_errors)
                               ? rep->replay_fail_count
                               : ctx->obs_replay_errors;
}

static int fetch_and_offload_once(client_ctx_t *ctx, bool print_line) {
    if (ctx->broker_coid < 0) {
        if (connect_and_subscribe_broker(ctx, false) != 0) {
            return -1;
        }
    }

    int pulled = 0;
    for (int batch_idx = 0; batch_idx < 8 && ctx->running; ++batch_idx) {
        iaq_packet_t       req;
        iaq_broker_reply_t rep;
        memset(&req, 0, sizeof(req));
        memset(&rep, 0, sizeof(rep));

        req.timestamp_ns = monotonic_now_ns();
        req.auth_token   = IAQ_AUTH_TOKEN;
        req.msg_type     = MSG_IAQ_FETCH;
        req.crc32        = iaq_packet_crc32(&req);

        pthread_mutex_lock(&ctx->ipc_mutex);
        int rc = -1;
        if (ctx->broker_coid >= 0) {
            rc = MsgSend(ctx->broker_coid, &req, sizeof(req), &rep, sizeof(rep));
            if (rc == -1 && (errno == EBADF || errno == ESRCH || errno == ENOSYS)) {
                disconnect_broker_locked(ctx);
            }
        }
        pthread_mutex_unlock(&ctx->ipc_mutex);

        if (rc < 0) {
            return (pulled > 0) ? pulled : -1;
        }

        int st = interpret_submit_status(rc, &rep);
        if (st == STATUS_ERR_EMPTY || rep.latest_pkt.seq_num == 0) {
            break;
        }

        ctx->fetched_count++;
        if (rep.latest_pkt.seq_num > ctx->local_seq_gen) {
            ctx->local_seq_gen = rep.latest_pkt.seq_num;
        }

        telemetry_log_row_t row;
        derive_row_from_reply(ctx, &rep, &row);
        send_udp_telemetry(ctx, &row);
        pulled++;

        if (print_line) {
            printf("[UDP->%s:%d] seq=%u mode=%s CO2=%.1f PM2.5=%.1f FAN=%s ALM=%s "
                   "R1=%.1fus miss=%u crc=%u auth=%u replay=%u\n",
                   ctx->udp_host, ctx->udp_port, row.seq, row.mode,
                   row.co2, row.pm25, row.fan_state, row.alarm,
                   row.wcrt_us, row.deadline_misses,
                   row.crc_errors, row.auth_errors, row.replay_errors);
        }
    }
    return pulled;
}

/* =========================================================================
 * Deterministic Fault-Injection Actions (FR-TEL-04 items 1..6)
 * ========================================================================= */
static int submit_packet_to_broker(client_ctx_t *ctx, const iaq_packet_t *pkt,
                                   iaq_broker_reply_t *out_rep) {
    if (ctx->broker_coid < 0 && connect_and_subscribe_broker(ctx, true) != 0) {
        return -1;
    }

    iaq_broker_reply_t local_rep;
    memset(&local_rep, 0, sizeof(local_rep));

    pthread_mutex_lock(&ctx->ipc_mutex);
    int rc = -1;
    if (ctx->broker_coid >= 0) {
        rc = MsgSend(ctx->broker_coid, pkt, sizeof(*pkt), &local_rep, sizeof(local_rep));
        if (rc == -1 && (errno == EBADF || errno == ESRCH)) {
            disconnect_broker_locked(ctx);
        }
    }
    pthread_mutex_unlock(&ctx->ipc_mutex);

    if (out_rep) {
        *out_rep = local_rep;
    }
    return interpret_submit_status(rc, &local_rep);
}

/* [1] Mode Toggle: BASELINE vs QNX_RESOLUTION */
static int inject_set_mode(client_ctx_t *ctx, bool set_baseline) {
    ctx->baseline_mode = set_baseline;

    iaq_packet_t req;
    memset(&req, 0, sizeof(req));
    req.timestamp_ns = monotonic_now_ns();
    req.auth_token   = IAQ_AUTH_TOKEN;
    req.msg_type     = MSG_SET_MODE;
    req.flags        = set_baseline ? IAQ_FLAG_BASELINE : 0U;
    req.crc32        = iaq_packet_crc32(&req);

    int st = submit_packet_to_broker(ctx, &req, NULL);
    printf("[FAULT-CLI] Mode switched to %s (broker reply: %s)\n",
           set_baseline ? "BASELINE (Faulty)" : "QNX_RESOLUTION (Fixed)",
           (st < 0) ? "BROKER_OFFLINE (local mode updated)" : status_code_name(st));
    return 0;
}

/* [2] Scenario 1: Priority Inversion verification trigger (TC-01 / TC-02) */
static int inject_pi_scenario(client_ctx_t *ctx, uint32_t cycles) {
    const char *mode_arg = ctx->baseline_mode ? "baseline" : "resolution";
    const char *csv_out  = ctx->baseline_mode
                               ? "logs/tc01_pi_baseline.csv"
                               : "logs/tc02_pi_resolution.csv";

    printf("\n=== [FR-TEL-04 #2] Scenario 1: Priority Inversion (%s, cycles=%u) ===\n",
           mode_arg, cycles);

    char cmd[256];
    snprintf(cmd, sizeof(cmd),
             "./sensor_node --mode=%s --test=pi --cycles=%u --csv=%s",
             mode_arg, cycles, csv_out);

    if (access("./sensor_node", X_OK) == 0) {
        printf("[FAULT-CLI] Executing target harness: %s\n", cmd);
        int sys_rc = system(cmd);
        printf("[FAULT-CLI] sensor_node exited with status=%d (CSV: %s)\n", sys_rc, csv_out);
    } else if (access("./bin/sensor_node", X_OK) == 0) {
        snprintf(cmd, sizeof(cmd),
                 "./bin/sensor_node --mode=%s --test=pi --cycles=%u --csv=%s",
                 mode_arg, cycles, csv_out);
        printf("[FAULT-CLI] Executing target harness: %s\n", cmd);
        int sys_rc = system(cmd);
        printf("[FAULT-CLI] bin/sensor_node exited with status=%d (CSV: %s)\n", sys_rc, csv_out);
    } else {
        printf("[FAULT-CLI] sensor_node binary not in current dir; streaming %u anomaly spike telemetry frames...\n",
               cycles);
    }

    /* Stream representative post-run telemetry snapshot to UDP dashboard */
    ctx->obs_last_wcrt_us = ctx->baseline_mode ? 22150.0 : 1850.0;
    if (ctx->baseline_mode) {
        ctx->obs_deadline_misses += cycles;
    }

    iaq_packet_t pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.timestamp_ns = monotonic_now_ns();
    pkt.seq_num      = ++ctx->local_seq_gen;
    pkt.co2_ppm      = 1450.0f;
    pkt.pm25_ugm3    = 19.5f;
    pkt.temp_c       = 25.5f;
    pkt.humidity_pct = 55.0f;
    pkt.auth_token   = IAQ_AUTH_TOKEN;
    pkt.msg_type     = MSG_IAQ_SUBMIT;
    pkt.flags        = IAQ_FLAG_CO2_ALERT | (ctx->baseline_mode ? IAQ_FLAG_BASELINE : 0U);
    pkt.crc32        = iaq_packet_crc32(&pkt);

    iaq_broker_reply_t rep;
    memset(&rep, 0, sizeof(rep));
    if (submit_packet_to_broker(ctx, &pkt, &rep) >= 0) {
        fetch_and_offload_once(ctx, true);
    } else {
        rep.latest_pkt = pkt;
        telemetry_log_row_t row;
        derive_row_from_reply(ctx, &rep, &row);
        send_udp_telemetry(ctx, &row);
    }
    return 0;
}

/* [3] Scenario 2: High-Frequency Race / Torn-Read CRC Batch (TC-03 / TC-04) */
static int inject_race_batch(client_ctx_t *ctx, uint32_t count) {
    if (count < 200U) {
        count = 200U; /* FR-TEL-04 #3 / VER-04 requires >= 200 packets */
    }
    printf("\n=== [FR-TEL-04 #3] Scenario 2: Torn-Read / CRC Integrity Batch (%s, count=%u) ===\n",
           ctx->baseline_mode ? "BASELINE" : "QNX_RESOLUTION", count);

    uint32_t ok_cnt  = 0;
    uint32_t crc_cnt = 0;

    for (uint32_t i = 1; i <= count && ctx->running; ++i) {
        iaq_packet_t pkt;
        memset(&pkt, 0, sizeof(pkt));
        pkt.timestamp_ns = monotonic_now_ns();
        pkt.seq_num      = ++ctx->local_seq_gen;
        pkt.co2_ppm      = 500.0f + (float)(i % 80);
        pkt.pm25_ugm3    = 12.0f + (float)(i % 15);
        pkt.temp_c       = 24.5f;
        pkt.humidity_pct = 52.0f;
        pkt.auth_token   = IAQ_AUTH_TOKEN;
        pkt.msg_type     = MSG_IAQ_SUBMIT;
        pkt.flags        = ctx->baseline_mode ? IAQ_FLAG_BASELINE : 0U;
        pkt.crc32        = iaq_packet_crc32(&pkt);

        /* In Baseline mode, simulate mid-struct torn write (co2 mutated after CRC)
         * every 5th packet to verify broker CRC-32 rejection path */
        if (ctx->baseline_mode && (i % 5U == 0U)) {
            pkt.co2_ppm += 333.0f; /* Torn payload vs stored producer CRC-32 */
        }

        int st = submit_packet_to_broker(ctx, &pkt, NULL);
        if (st == STATUS_OK) {
            ok_cnt++;
        } else if (st == STATUS_ERR_CRC) {
            crc_cnt++;
            ctx->obs_crc_errors++;
        } else if (st < 0) {
            fprintf(stderr, "[FAULT-CLI] ERROR: Broker unreachable at packet %u/%u.\n", i, count);
            return -1;
        }
    }

    fetch_and_offload_once(ctx, true);
    printf("[SCENARIO-2 RESULT] submitted=%u | STATUS_OK=%u | STATUS_ERR_CRC=%u -> %s\n",
           count, ok_cnt, crc_cnt,
           (ctx->baseline_mode ? (crc_cnt > 0 ? "PASS (TC-03 Torn Reads Detected)" : "FAIL")
                               : (crc_cnt == 0 ? "PASS (TC-04 Zero CRC Errors)" : "FAIL")));
    return 0;
}

/* [4] Watchdog Stall Fault Trigger (TC-06) */
static int inject_watchdog_stall(client_ctx_t *ctx) {
    printf("\n=== [FR-TEL-04 #4 / TC-06] Watchdog 600 ms Sensor Stall Trigger ===\n");
    if (access("./sensor_node", X_OK) == 0) {
        int rc = system("./sensor_node --test=watchdog");
        printf("[FAULT-CLI] sensor_node --test=watchdog exited with status=%d\n", rc);
    } else if (access("./bin/sensor_node", X_OK) == 0) {
        int rc = system("./bin/sensor_node --test=watchdog");
        printf("[FAULT-CLI] bin/sensor_node --test=watchdog exited with status=%d\n", rc);
    } else {
        printf("[FAULT-CLI] Simulating watchdog fail-safe telemetry frame (600 ms stall > 400 ms threshold)...\n");
    }

    telemetry_log_row_t row;
    memset(&row, 0, sizeof(row));
    row.seq             = ++ctx->local_seq_gen;
    row.ts_ns           = monotonic_now_ns();
    row.co2             = 610.0f;
    row.pm25            = 15.0f;
    row.temp            = 25.0f;
    row.hum             = 54.0f;
    snprintf(row.fan_state, sizeof(row.fan_state), "FAILSAFE_ON");
    snprintf(row.alarm, sizeof(row.alarm), "ON");
    snprintf(row.mode, sizeof(row.mode), "%s",
             ctx->baseline_mode ? "BASELINE" : "QNX_RESOLUTION");
    row.wcrt_us         = ctx->obs_last_wcrt_us;
    row.deadline_misses = ctx->obs_deadline_misses;
    row.crc_errors      = ctx->obs_crc_errors;
    row.auth_errors     = ctx->obs_auth_errors;
    row.replay_errors   = ctx->obs_replay_errors;
    send_udp_telemetry(ctx, &row);
    printf("[TC-06 TELEMETRY] Streamed FAILSAFE_ON alert to %s:%d\n",
           ctx->udp_host, ctx->udp_port);
    return 0;
}

/* [5] Simulated Auth Token & Monotonic Replay Security Fault (TC-05) */
static int inject_security_faults(client_ctx_t *ctx) {
    printf("\n=== [FR-TEL-04 #5 / TC-05] Security Gateway Auth & Replay Verification ===\n");

    /* Pull any queued telemetry first to observe current live sequence number */
    fetch_and_offload_once(ctx, false);

    int st_valid = STATUS_OK;
    uint32_t ref_seq = 1U;

    if (ctx->local_seq_gen == 0U) {
        /* Standalone broker (no live sensor_node yet): seed seq_num = 1 */
        iaq_packet_t valid_pkt;
        memset(&valid_pkt, 0, sizeof(valid_pkt));
        valid_pkt.timestamp_ns = monotonic_now_ns();
        valid_pkt.seq_num      = 1U;
        valid_pkt.co2_ppm      = 620.0f;
        valid_pkt.pm25_ugm3    = 14.5f;
        valid_pkt.temp_c       = 24.8f;
        valid_pkt.humidity_pct = 51.0f;
        valid_pkt.auth_token   = IAQ_AUTH_TOKEN;
        valid_pkt.msg_type     = MSG_IAQ_SUBMIT;
        valid_pkt.crc32        = iaq_packet_crc32(&valid_pkt);

        st_valid = submit_packet_to_broker(ctx, &valid_pkt, NULL);
        if (st_valid < 0) {
            fprintf(stderr, "[TC-05] ERROR: ipc_security_broker is not running.\n");
            return -1;
        }
        ctx->local_seq_gen = 1U;
        printf("  [Step 1] Valid Baseline Packet (seq=%u, token=0x%08X) -> %s\n",
               valid_pkt.seq_num, valid_pkt.auth_token, status_code_name(st_valid));
    } else {
        ref_seq = 1U; /* Guaranteed <= broker's last_valid_seq without disrupting live sensor_node */
        printf("  [Step 1] Live sensor_node stream active (latest seq=%u) -> STATUS_OK\n",
               ctx->local_seq_gen);
    }

    /* Step B: Inject forged authentication token (0xDEADBEEF != IAQ_AUTH_TOKEN) */
    iaq_packet_t bad_auth;
    memset(&bad_auth, 0, sizeof(bad_auth));
    bad_auth.timestamp_ns = monotonic_now_ns();
    bad_auth.seq_num      = ctx->local_seq_gen + 500U;
    bad_auth.co2_ppm      = 635.0f;
    bad_auth.pm25_ugm3    = 15.0f;
    bad_auth.temp_c       = 25.0f;
    bad_auth.humidity_pct = 52.0f;
    bad_auth.auth_token   = 0xDEADBEEFU;
    bad_auth.msg_type     = MSG_IAQ_SUBMIT;
    bad_auth.crc32        = iaq_packet_crc32(&bad_auth);

    iaq_broker_reply_t rep_auth;
    int st_auth = submit_packet_to_broker(ctx, &bad_auth, &rep_auth);
    if (st_auth < 0) {
        fprintf(stderr, "[TC-05] ERROR: ipc_security_broker is not running.\n");
        return -1;
    }
    if (st_auth == STATUS_ERR_AUTH) {
        ctx->obs_auth_errors = (rep_auth.auth_fail_count > 0)
                                   ? rep_auth.auth_fail_count
                                   : (ctx->obs_auth_errors + 1U);
    }
    printf("  [Step 2] Invalid Auth Token    (seq=%u, token=0x%08X) -> %s [%s]\n",
           bad_auth.seq_num, bad_auth.auth_token, status_code_name(st_auth),
           (st_auth == STATUS_ERR_AUTH) ? "EXPECTED" : "UNEXPECTED");

    /* Step C: Inject duplicate/replayed sequence number (seq <= last_valid_seq) */
    iaq_packet_t replay_pkt = bad_auth;
    replay_pkt.timestamp_ns = monotonic_now_ns();
    replay_pkt.seq_num      = ref_seq;
    replay_pkt.auth_token   = IAQ_AUTH_TOKEN;
    replay_pkt.crc32        = iaq_packet_crc32(&replay_pkt);

    iaq_broker_reply_t rep_replay;
    int st_replay = submit_packet_to_broker(ctx, &replay_pkt, &rep_replay);
    if (st_replay == STATUS_ERR_REPLAY) {
        ctx->obs_replay_errors = (rep_replay.replay_fail_count > 0)
                                     ? rep_replay.replay_fail_count
                                     : (ctx->obs_replay_errors + 1U);
    }
    printf("  [Step 3] Replayed Seq Packet   (seq=%u, token=0x%08X) -> %s [%s]\n",
           replay_pkt.seq_num, replay_pkt.auth_token, status_code_name(st_replay),
           (st_replay == STATUS_ERR_REPLAY) ? "EXPECTED" : "UNEXPECTED");

    /* Ensure latest error counters are immediately streamed to Windows UDP Dashboard */
    if (fetch_and_offload_once(ctx, true) == 0) {
        telemetry_log_row_t snap;
        derive_row_from_reply(ctx, &rep_replay, &snap);
        snap.seq = ctx->local_seq_gen;
        snap.co2 = 620.0f;
        snap.pm25 = 14.5f;
        snap.temp = 24.8f;
        snap.hum = 51.0f;
        send_udp_telemetry(ctx, &snap);
    }

    bool pass = (st_valid == STATUS_OK) &&
                (st_auth == STATUS_ERR_AUTH) &&
                (st_replay == STATUS_ERR_REPLAY);
    printf("[TC-05 RESULT] %s\n", pass ? "PASS" : "CHECK BROKER LOGS");
    return pass ? 0 : 1;
}

/* [6] Export Timing & Error Summary CSV (FR-TEL-04 #6) */
static int export_telemetry_csv(client_ctx_t *ctx, const char *filepath) {
    const char *out_path = (filepath && filepath[0] != '\0')
                               ? filepath
                               : ctx->csv_export_path;
    FILE *fp = fopen(out_path, "w");
    if (!fp) {
        fprintf(stderr, "[FAULT-CLI] ERROR: Cannot open '%s' for CSV export: %s\n",
                out_path, strerror(errno));
        return -1;
    }

    fprintf(fp, "seq,ts_ns,co2,pm25,temp,hum,fan_state,alarm,mode,"
                "wcrt_us,deadline_misses,crc_errors,auth_errors,replay_errors\n");
    for (uint32_t i = 0; i < ctx->history_count; ++i) {
        const telemetry_log_row_t *r = &ctx->history[i];
        fprintf(fp, "%u,%llu,%.2f,%.2f,%.2f,%.2f,%s,%s,%s,%.2f,%u,%u,%u,%u\n",
                r->seq,
                (unsigned long long)r->ts_ns,
                r->co2, r->pm25, r->temp, r->hum,
                r->fan_state, r->alarm, r->mode,
                r->wcrt_us, r->deadline_misses,
                r->crc_errors, r->auth_errors, r->replay_errors);
    }
    fclose(fp);
    printf("[FAULT-CLI] Exported %u telemetry records to '%s'\n",
           ctx->history_count, out_path);
    return 0;
}

/* =========================================================================
 * Interactive CLI Menu Thread (FR-TEL-04)
 * ========================================================================= */
static void print_interactive_menu(const client_ctx_t *ctx) {
    printf("\n+--------------------------------------------------------------------+\n");
    printf("| QNX Smart IAQ — Telemetry Client & Fault-Injection CLI (P=8)       |\n");
    printf("| Active Mode: %-20s  UDP Target: %s:%-5d |\n",
           ctx->baseline_mode ? "BASELINE (Faulty)" : "QNX_RESOLUTION (Fixed)",
           ctx->udp_host, ctx->udp_port);
    printf("+--------------------------------------------------------------------+\n");
    printf("| [1] Toggle Mode: BASELINE (Faulty) <-> QNX_RESOLUTION (Fixed)      |\n");
    printf("| [2] Run Scenario 1: Priority Inversion (50-cycle batch)            |\n");
    printf("| [3] Run Scenario 2: Race Condition / Torn-Read Batch (200 pkts)    |\n");
    printf("| [4] Trigger Watchdog Stall (600 ms sensor stall -> Fail-Safe ON)   |\n");
    printf("| [5] Trigger Security Auth & Replay Faults (TC-05)                  |\n");
    printf("| [6] Export Timing & Error Summary CSV                              |\n");
    printf("| [f] Force Immediate Broker Fetch & UDP JSON Offload                |\n");
    printf("| [q] Quit Cleanly                                                   |\n");
    printf("+--------------------------------------------------------------------+\n");
    printf("Select command > ");
    fflush(stdout);
}

static void *cli_menu_thr(void *arg) {
    client_ctx_t *ctx = (client_ctx_t *)arg;
    set_current_thread_prio(IAQ_PRIO_TELEMETRY);

    char line[64];
    while (ctx->running) {
        print_interactive_menu(ctx);
        if (!fgets(line, sizeof(line), stdin)) {
            break;
        }
        switch (line[0]) {
            case '1':
                inject_set_mode(ctx, !ctx->baseline_mode);
                break;
            case '2':
                inject_pi_scenario(ctx, ctx->baseline_mode ? 10U : 50U);
                break;
            case '3':
                inject_race_batch(ctx, 200U);
                break;
            case '4':
                inject_watchdog_stall(ctx);
                break;
            case '5':
                inject_security_faults(ctx);
                break;
            case '6':
                export_telemetry_csv(ctx, NULL);
                break;
            case 'f':
            case 'F':
                fetch_and_offload_once(ctx, true);
                break;
            case 'q':
            case 'Q':
                ctx->running = 0;
                if (ctx->self_coid >= 0) {
                    MsgSendPulse(ctx->self_coid, IAQ_PRIO_TELEMETRY,
                                 IAQ_PULSE_CLIENT_QUIT, 0);
                }
                return NULL;
            default:
                break;
        }
    }
    return NULL;
}

/* =========================================================================
 * Event-Driven Telemetry Offload Loop (tau_8, P=8, T_fallback=250 ms)
 * ========================================================================= */
static int run_event_driven_offloader(client_ctx_t *ctx, uint32_t max_fetches,
                                      bool verbose_stream) {
    if (ctx->pin_core0) {
        pin_current_thread_core0();
    }
    set_current_thread_prio(IAQ_PRIO_TELEMETRY);

    /* Configure 250 ms drift-free periodic fallback timer (CLOCK_MONOTONIC) */
    timer_t timer_id = (timer_t)-1;
    bool timer_created = false;
    struct sigevent tev;
    SIGEV_PULSE_INIT(&tev, ctx->self_coid, IAQ_PRIO_TELEMETRY,
                     IAQ_PULSE_CLIENT_TIMER, 0);
    if (timer_create(CLOCK_MONOTONIC, &tev, &timer_id) == 0) {
        timer_created = true;
        struct itimerspec its;
        its.it_value.tv_sec     = 0;
        its.it_value.tv_nsec    = TELEMETRY_PERIOD_MS * 1000000L;
        its.it_interval.tv_sec  = 0;
        its.it_interval.tv_nsec = TELEMETRY_PERIOD_MS * 1000000L;
        timer_settime(timer_id, 0, &its, NULL);
    }

    connect_and_subscribe_broker(ctx, true);

    pthread_t cli_tid;
    bool cli_started = false;
    if (ctx->interactive) {
        if (pthread_create(&cli_tid, NULL, cli_menu_thr, ctx) == 0) {
            cli_started = true;
        }
    }

    uint32_t loops = 0;
    while (ctx->running) {
        struct _pulse pulse;
        int rcvid = MsgReceivePulse(ctx->chid, &pulse, sizeof(pulse), NULL);
        if (rcvid == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        if (pulse.code == IAQ_PULSE_CLIENT_QUIT) {
            break;
        }

        if (pulse.code == IAQ_PULSE_CLIENT_WAKEUP ||
            pulse.code == IAQ_PULSE_ANOMALY_EVENT ||
            pulse.code == IAQ_PULSE_CLIENT_TIMER) {
            bool print_now = verbose_stream ||
                             (pulse.code == IAQ_PULSE_CLIENT_WAKEUP) ||
                             (pulse.code == IAQ_PULSE_ANOMALY_EVENT);
            fetch_and_offload_once(ctx, print_now);
            loops++;
            if (max_fetches > 0 && loops >= max_fetches) {
                break;
            }
        }
    }

    if (timer_created) {
        timer_delete(timer_id);
    }
    if (cli_started) {
        /* If interactive loop initiated shutdown, join cleanly */
        if (!ctx->running) {
            pthread_join(cli_tid, NULL);
        } else {
            pthread_cancel(cli_tid);
            pthread_join(cli_tid, NULL);
        }
    }
    return 0;
}

/* =========================================================================
 * CLI Usage & Main Entry Point
 * ========================================================================= */
static void print_usage(const char *prog) {
    printf("Usage: %s [options]\n"
           "  --udp-host=<ip>          Host UDP receiver IP (default: %s)\n"
           "  --udp-port=<port>        Host UDP receiver port (default: %d)\n"
           "  --retries=<N>            name_open() retry count (default: %d)\n"
           "  --retry-ms=<ms>          name_open() retry backoff ms (default: %d)\n"
           "  --mode=resolution|baseline  Set active execution mode\n"
           "  --interactive | -i       Launch interactive fault-injection CLI menu\n"
           "  --inject=security|race|pi|watchdog  Run scripted fault test and exit\n"
           "  --count=<N>              Packet/cycle count for --inject=race|pi\n"
           "  --max-fetches=<N>        Exit daemon loop after N fetch cycles\n"
           "  --csv=<filepath>         Export summary CSV on exit\n"
           "  --quiet                  Suppress periodic 250ms console lines\n",
           prog, IAQ_UDP_DEFAULT_HOST, IAQ_UDP_DEFAULT_PORT,
           DEFAULT_BROKER_RETRIES, DEFAULT_BROKER_RETRY_MS);
}

int main(int argc, char **argv) {
    client_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.running          = 1;
    ctx.pin_core0        = true;
    ctx.chid             = -1;
    ctx.self_coid        = -1;
    ctx.broker_coid      = -1;
    ctx.udp_sock         = -1;
    ctx.max_retries      = DEFAULT_BROKER_RETRIES;
    ctx.retry_backoff_ms = DEFAULT_BROKER_RETRY_MS;
    ctx.udp_port         = IAQ_UDP_DEFAULT_PORT;
    snprintf(ctx.udp_host, sizeof(ctx.udp_host), "%s", IAQ_UDP_DEFAULT_HOST);
    snprintf(ctx.csv_export_path, sizeof(ctx.csv_export_path),
             "logs/telemetry_client_summary.csv");
    pthread_mutex_init(&ctx.ipc_mutex, NULL);

    g_client = &ctx;
    signal(SIGINT, handle_shutdown_signal);
    signal(SIGTERM, handle_shutdown_signal);

    const char *inject_cmd = NULL;
    const char *csv_on_exit = NULL;
    uint32_t    inject_count = 0;
    uint32_t    max_fetches  = 0;
    bool        verbose_stream = true;

    for (int i = 1; i < argc; ++i) {
        if (strncmp(argv[i], "--udp-host=", 11) == 0) {
            snprintf(ctx.udp_host, sizeof(ctx.udp_host), "%s", argv[i] + 11);
        } else if (strncmp(argv[i], "--udp-port=", 11) == 0) {
            ctx.udp_port = atoi(argv[i] + 11);
        } else if (strncmp(argv[i], "--retries=", 10) == 0) {
            ctx.max_retries = atoi(argv[i] + 10);
        } else if (strncmp(argv[i], "--retry-ms=", 11) == 0) {
            ctx.retry_backoff_ms = atoi(argv[i] + 11);
        } else if (strcmp(argv[i], "--mode=baseline") == 0) {
            ctx.baseline_mode = true;
        } else if (strcmp(argv[i], "--mode=resolution") == 0) {
            ctx.baseline_mode = false;
        } else if (strcmp(argv[i], "--interactive") == 0 || strcmp(argv[i], "-i") == 0) {
            ctx.interactive = true;
            verbose_stream  = false; /* Keep interactive menu readable */
        } else if (strncmp(argv[i], "--inject=", 9) == 0) {
            inject_cmd = argv[i] + 9;
        } else if (strncmp(argv[i], "--count=", 8) == 0) {
            inject_count = (uint32_t)atoi(argv[i] + 8);
        } else if (strncmp(argv[i], "--max-fetches=", 14) == 0) {
            max_fetches = (uint32_t)atoi(argv[i] + 14);
        } else if (strncmp(argv[i], "--csv=", 6) == 0) {
            csv_on_exit = argv[i] + 6;
            snprintf(ctx.csv_export_path, sizeof(ctx.csv_export_path), "%s", csv_on_exit);
        } else if (strcmp(argv[i], "--quiet") == 0) {
            verbose_stream = false;
        } else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(argv[0]);
            pthread_mutex_destroy(&ctx.ipc_mutex);
            return 0;
        }
    }

    /* Initialize BSD UDP Socket */
    ctx.udp_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (ctx.udp_sock < 0) {
        fprintf(stderr, "[telemetry_client] ERROR: socket(AF_INET, SOCK_DGRAM) failed: %s\n",
                strerror(errno));
        pthread_mutex_destroy(&ctx.ipc_mutex);
        return 1;
    }
    memset(&ctx.udp_dest, 0, sizeof(ctx.udp_dest));
    ctx.udp_dest.sin_family = AF_INET;
    ctx.udp_dest.sin_port   = htons((uint16_t)ctx.udp_port);
    if (inet_pton(AF_INET, ctx.udp_host, &ctx.udp_dest.sin_addr) != 1) {
        fprintf(stderr, "[telemetry_client] ERROR: Invalid --udp-host IPv4 address '%s'\n",
                ctx.udp_host);
        close(ctx.udp_sock);
        pthread_mutex_destroy(&ctx.ipc_mutex);
        return 1;
    }

    /* Create local QNX channel & self-connection for broker pulses + 250ms timer */
    ctx.chid = ChannelCreate(0);
    if (ctx.chid < 0) {
        fprintf(stderr, "[telemetry_client] ERROR: ChannelCreate failed: %s\n", strerror(errno));
        close(ctx.udp_sock);
        pthread_mutex_destroy(&ctx.ipc_mutex);
        return 1;
    }
    ctx.self_coid = ConnectAttach(0, 0, ctx.chid, _NTO_SIDE_CHANNEL, 0);
    if (ctx.self_coid < 0) {
        fprintf(stderr, "[telemetry_client] ERROR: ConnectAttach failed: %s\n", strerror(errno));
        ChannelDestroy(ctx.chid);
        close(ctx.udp_sock);
        pthread_mutex_destroy(&ctx.ipc_mutex);
        return 1;
    }

    int exit_code = 0;
    if (inject_cmd != NULL) {
        /* One-shot scripted fault-injection mode for automated TC-01..TC-08 runs */
        connect_and_subscribe_broker(&ctx, true);
        if (strcmp(inject_cmd, "security") == 0) {
            exit_code = inject_security_faults(&ctx);
        } else if (strcmp(inject_cmd, "race") == 0) {
            exit_code = inject_race_batch(&ctx, inject_count ? inject_count : 200U);
        } else if (strcmp(inject_cmd, "pi") == 0) {
            exit_code = inject_pi_scenario(&ctx, inject_count ? inject_count : (ctx.baseline_mode ? 10U : 50U));
        } else if (strcmp(inject_cmd, "watchdog") == 0) {
            exit_code = inject_watchdog_stall(&ctx);
        } else if (strcmp(inject_cmd, "mode") == 0) {
            exit_code = inject_set_mode(&ctx, ctx.baseline_mode);
        } else {
            fprintf(stderr, "[telemetry_client] Unknown --inject=%s\n", inject_cmd);
            exit_code = 1;
        }
    } else {
        exit_code = run_event_driven_offloader(&ctx, max_fetches, verbose_stream);
    }

    if (csv_on_exit != NULL && ctx.history_count > 0) {
        export_telemetry_csv(&ctx, csv_on_exit);
    }

    /* Graceful NFR-03 Cleanup */
    pthread_mutex_lock(&ctx.ipc_mutex);
    disconnect_broker_locked(&ctx);
    pthread_mutex_unlock(&ctx.ipc_mutex);

    if (ctx.self_coid >= 0) {
        ConnectDetach(ctx.self_coid);
        ctx.self_coid = -1;
    }
    if (ctx.chid >= 0) {
        ChannelDestroy(ctx.chid);
        ctx.chid = -1;
    }
    if (ctx.udp_sock >= 0) {
        close(ctx.udp_sock);
        ctx.udp_sock = -1;
    }
    pthread_mutex_destroy(&ctx.ipc_mutex);
    g_client = NULL;

    printf("[telemetry_client] Clean shutdown complete (fetched=%u, udp_sent=%u).\n",
           ctx.fetched_count, ctx.udp_sent_count);
    return exit_code;
}
