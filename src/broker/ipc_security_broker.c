/*
 * Process 2: ipc_security_broker v2 (Member 3 - Alfred)
 * QNX Neutrino RTOS 8.0 (x86_64) - Smart IAQ & Ventilation Control System (SIL)
 *
 * Integration-ready QNX IPC & Security Gateway aligned with:
 *   - include/iaq_protocol.h (untouched canonical contract)
 *   - REQUIREMENTS.md §3.3 (FR-IPC-01..04), §4.1 (tau_3: SCHED_FIFO P=20, Core 0), §6.2
 *   - docs/handoff.md §3.2 (Gan P1 -> Alfred P2 -> Lee P3/P4 integration)
 *
 * Features in v2:
 *   - Real-time SCHED_FIFO (IAQ_PRIO_BROKER = 20) + Core 0 pinning via ThreadCtl
 *   - Named channel IAQ_BROKER_NAME ("iaq_security_broker") via name_attach()
 *   - Validation pipeline: Auth Token -> CRC-32 -> Monotonic Sequence (Replay)
 *   - Multi-subscriber MsgDeliverEvent() (up to 4 subscribers) with per-scoid
 *     _PULSE_CODE_DISCONNECT cleanup (ConnectDetach)
 *   - Live per-packet console logging (default) + optional --quiet and --log=<csv>
 *   - Built-in --demo interactive Before/After toggle for standalone presentation
 */

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include <time.h>
#include <unistd.h>

#include "iaq_protocol.h"

/* =========================================================================
 * Broker IPC Reply & Request Wire Formats
 * ========================================================================= */
typedef struct {
    uint32_t     status;            /* enum iaq_status_code                  */
    uint32_t     valid_count;       /* Total accepted packets                */
    uint32_t     crc_fail_count;    /* Total CRC-32 failures (torn reads)    */
    uint32_t     auth_fail_count;   /* Total invalid auth_token rejections   */
    uint32_t     replay_fail_count; /* Total non-monotonic seq rejections    */
    uint32_t     mode;              /* 0 = RESOLUTION, 1 = BASELINE          */
    iaq_packet_t latest_pkt;        /* Populated on MSG_IAQ_FETCH            */
} broker_reply_t;

typedef union {
    struct _pulse pulse;
    struct {
        iaq_packet_t    pkt;
        struct sigevent event;      /* Populated by MSG_SUBSCRIBE_EVENT      */
    } req;
} broker_msg_t;

/* =========================================================================
 * Broker State & Multi-Subscriber Registry
 * ========================================================================= */
#define BROKER_QUEUE_CAP    64U
#define BROKER_MAX_SUBS     4U

typedef struct {
    bool            active;
    int             rcvid;
    int             scoid;
    struct sigevent event;
} broker_sub_t;

typedef struct {
    iaq_packet_t queue[BROKER_QUEUE_CAP];
    uint32_t     head;
    uint32_t     tail;
    uint32_t     count;

    uint32_t     last_valid_seq;
    uint32_t     valid_count;
    uint32_t     crc_fail_count;
    uint32_t     auth_fail_count;
    uint32_t     replay_fail_count;

    broker_sub_t subs[BROKER_MAX_SUBS];

    bool         baseline_mode;     /* true = BASELINE, false = RESOLUTION   */
    bool         quiet_mode;        /* true = suppress per-packet stdout     */
    FILE        *csv_fp;            /* optional CSV log file (--log=<path>)  */
} broker_state_t;

static volatile sig_atomic_t g_running = 1;
static int g_chid = -1;

static void handle_signal(int sig) {
    (void)sig;
    g_running = 0;
}

static uint64_t now_monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void configure_rt_core0(void) {
    /* Pin to Core 0 (REQUIREMENTS.md §4.1) */
    unsigned runmask = 1U;
    if (ThreadCtl(_NTO_TCTL_RUNMASK, (void *)(uintptr_t)runmask) == -1) {
        fprintf(stderr, "[BROKER] Warning: Core 0 pin failed: %s\n", strerror(errno));
    }

    /* Set SCHED_FIFO at base priority IAQ_PRIO_BROKER (20) */
    struct sched_param sp;
    memset(&sp, 0, sizeof(sp));
    sp.sched_priority = IAQ_PRIO_BROKER;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);
    if (rc != 0) {
        fprintf(stderr, "[BROKER] Warning: SCHED_FIFO P=%d failed: %s\n",
                IAQ_PRIO_BROKER, strerror(rc));
    }
}

static void broker_reset_stats(broker_state_t *st) {
    st->head = 0U;
    st->tail = 0U;
    st->count = 0U;
    st->last_valid_seq = 0U;
    st->valid_count = 0U;
    st->crc_fail_count = 0U;
    st->auth_fail_count = 0U;
    st->replay_fail_count = 0U;
}

static void broker_enqueue(broker_state_t *st, const iaq_packet_t *pkt) {
    st->queue[st->head] = *pkt;
    st->head = (st->head + 1U) % BROKER_QUEUE_CAP;
    if (st->count == BROKER_QUEUE_CAP) {
        st->tail = (st->tail + 1U) % BROKER_QUEUE_CAP; /* overwrite oldest */
    } else {
        st->count++;
    }
}

static bool broker_dequeue(broker_state_t *st, iaq_packet_t *out) {
    if (st->count == 0U) {
        return false;
    }
    *out = st->queue[st->tail];
    st->tail = (st->tail + 1U) % BROKER_QUEUE_CAP;
    st->count--;
    return true;
}

static void fill_reply_stats(const broker_state_t *st, broker_reply_t *rep, uint32_t status) {
    memset(rep, 0, sizeof(*rep));
    rep->status            = status;
    rep->valid_count       = st->valid_count;
    rep->crc_fail_count    = st->crc_fail_count;
    rep->auth_fail_count   = st->auth_fail_count;
    rep->replay_fail_count = st->replay_fail_count;
    rep->mode              = st->baseline_mode ? 1U : 0U;
}

static void sub_register(broker_state_t *st, int rcvid, int scoid, const struct sigevent *ev) {
    /* Update existing entry for this scoid if already registered */
    for (uint32_t i = 0U; i < BROKER_MAX_SUBS; ++i) {
        if (st->subs[i].active && st->subs[i].scoid == scoid) {
            st->subs[i].rcvid = rcvid;
            st->subs[i].event = *ev;
            return;
        }
    }
    /* Otherwise claim first free slot */
    for (uint32_t i = 0U; i < BROKER_MAX_SUBS; ++i) {
        if (!st->subs[i].active) {
            st->subs[i].active = true;
            st->subs[i].rcvid  = rcvid;
            st->subs[i].scoid  = scoid;
            st->subs[i].event  = *ev;
            return;
        }
    }
}

static void sub_remove_scoid(broker_state_t *st, int scoid) {
    for (uint32_t i = 0U; i < BROKER_MAX_SUBS; ++i) {
        if (st->subs[i].active && st->subs[i].scoid == scoid) {
            st->subs[i].active = false;
        }
    }
}

static void sub_notify_all(broker_state_t *st) {
    for (uint32_t i = 0U; i < BROKER_MAX_SUBS; ++i) {
        if (st->subs[i].active) {
            if (MsgDeliverEvent(st->subs[i].rcvid, &st->subs[i].event) == -1) {
                st->subs[i].active = false;
            }
        }
    }
}

static const char *status_to_str(uint32_t status) {
    switch (status) {
    case STATUS_OK:         return "STATUS_OK";
    case STATUS_ERR_AUTH:   return "STATUS_ERR_AUTH";
    case STATUS_ERR_CRC:    return "STATUS_ERR_CRC";
    case STATUS_ERR_REPLAY: return "STATUS_ERR_REPLAY";
    case STATUS_ERR_EMPTY:  return "STATUS_ERR_EMPTY";
    default:                return "STATUS_ERR_PARAM";
    }
}

static void log_csv_row(broker_state_t *st, const iaq_packet_t *pkt,
                        uint32_t status, uint32_t expected_crc) {
    if (st->csv_fp == NULL) {
        return;
    }
    fprintf(st->csv_fp,
            "%llu,%u,%.2f,%.2f,%.2f,%.2f,0x%04X,%s,0x%08X,0x%08X,%u,%u,%u,%u\n",
            (unsigned long long)pkt->timestamp_ns,
            pkt->seq_num,
            pkt->co2_ppm,
            pkt->pm25_ugm3,
            pkt->temp_c,
            pkt->humidity_pct,
            pkt->flags,
            status_to_str(status),
            pkt->crc32,
            expected_crc,
            st->valid_count,
            st->crc_fail_count,
            st->auth_fail_count,
            st->replay_fail_count);
}

/* =========================================================================
 * FR-IPC-03: Packet Validation (Auth -> CRC-32 -> Monotonic Replay)
 * ========================================================================= */
static uint32_t validate_and_accept(broker_state_t *st, const iaq_packet_t *pkt) {
    uint32_t expected_crc = iaq_packet_crc32(pkt);
    bool is_alert = ((pkt->flags & (IAQ_FLAG_CO2_ALERT | IAQ_FLAG_PM25_ALERT)) != 0U);

    /* 1. Simulated Authentication Token check */
    if (pkt->auth_token != IAQ_AUTH_TOKEN) {
        st->auth_fail_count++;
        if (!st->quiet_mode) {
            printf("[BROKER] seq=%-4u | CO2=%6.1f ppm | PM2.5=%5.1f | T=%4.1fC | H=%4.1f%% | REJECT: STATUS_ERR_AUTH (tok=0x%08X)\n",
                   pkt->seq_num, pkt->co2_ppm, pkt->pm25_ugm3,
                   pkt->temp_c, pkt->humidity_pct, pkt->auth_token);
            fflush(stdout);
        }
        log_csv_row(st, pkt, STATUS_ERR_AUTH, expected_crc);
        return STATUS_ERR_AUTH;
    }

    /* 2. CRC-32 Integrity check (detects torn reads from Scenario 2 race) */
    if (expected_crc != pkt->crc32) {
        st->crc_fail_count++;
        if (!st->quiet_mode) {
            printf("[BROKER] seq=%-4u | CO2=%6.1f ppm | PM2.5=%5.1f | T=%4.1fC | H=%4.1f%% | REJECT: STATUS_ERR_CRC (got=0x%08X exp=0x%08X) [TORN READ!]\n",
                   pkt->seq_num, pkt->co2_ppm, pkt->pm25_ugm3,
                   pkt->temp_c, pkt->humidity_pct, pkt->crc32, expected_crc);
            fflush(stdout);
        }
        log_csv_row(st, pkt, STATUS_ERR_CRC, expected_crc);
        return STATUS_ERR_CRC;
    }

    /* 3. Monotonic Sequence Replay check */
    if (pkt->seq_num <= st->last_valid_seq) {
        st->replay_fail_count++;
        if (!st->quiet_mode) {
            printf("[BROKER] seq=%-4u | CO2=%6.1f ppm | PM2.5=%5.1f | T=%4.1fC | H=%4.1f%% | REJECT: STATUS_ERR_REPLAY (last=%u)\n",
                   pkt->seq_num, pkt->co2_ppm, pkt->pm25_ugm3,
                   pkt->temp_c, pkt->humidity_pct, st->last_valid_seq);
            fflush(stdout);
        }
        log_csv_row(st, pkt, STATUS_ERR_REPLAY, expected_crc);
        return STATUS_ERR_REPLAY;
    }

    st->last_valid_seq = pkt->seq_num;
    st->valid_count++;
    broker_enqueue(st, pkt);

    if (!st->quiet_mode) {
        printf("[BROKER] seq=%-4u | CO2=%6.1f ppm | PM2.5=%5.1f | T=%4.1fC | H=%4.1f%% | ACCEPT: STATUS_OK (crc=0x%08X)%s\n",
               pkt->seq_num, pkt->co2_ppm, pkt->pm25_ugm3,
               pkt->temp_c, pkt->humidity_pct, pkt->crc32,
               is_alert ? " [ALERT]" : "");
        fflush(stdout);
    }
    log_csv_row(st, pkt, STATUS_OK, expected_crc);

    /* FR-IPC-04: Notify all registered subscribers on validated anomaly */
    if (is_alert) {
        sub_notify_all(st);
    }

    return STATUS_OK;
}

/* =========================================================================
 * Built-in Presentation Demo Harness (--demo)
 * ========================================================================= */
typedef struct {
    iaq_packet_t    shared_slot;
    pthread_mutex_t lock;
    volatile bool   use_mutex;
    volatile bool   stop_writer;
} demo_ctx_t;

static void *demo_writer_thread(void *arg) {
    demo_ctx_t *ctx = (demo_ctx_t *)arg;
    uint32_t seq = 1U;

    while (!ctx->stop_writer) {
        if (ctx->use_mutex) {
            pthread_mutex_lock(&ctx->lock);
        }

        ctx->shared_slot.timestamp_ns   = now_monotonic_ns();
        ctx->shared_slot.trigger_cycles = ClockCycles();
        ctx->shared_slot.seq_num        = seq;
        ctx->shared_slot.co2_ppm        = 450.0f + (float)(seq % 900U);
        ctx->shared_slot.pm25_ugm3      = 12.0f + (float)(seq % 40U);
        ctx->shared_slot.temp_c         = 24.5f;
        ctx->shared_slot.humidity_pct   = 55.0f;
        ctx->shared_slot.auth_token     = IAQ_AUTH_TOKEN;
        ctx->shared_slot.msg_type       = MSG_IAQ_SUBMIT;
        ctx->shared_slot.flags          = (ctx->shared_slot.co2_ppm > IAQ_CO2_ALERT_PPM)
                                            ? IAQ_FLAG_CO2_ALERT : 0U;
        if (!ctx->use_mutex) {
            ctx->shared_slot.flags |= IAQ_FLAG_BASELINE;
            sched_yield(); /* Expose torn-read window before CRC-32 is written */
        }

        ctx->shared_slot.crc32 = iaq_packet_crc32(&ctx->shared_slot);

        if (ctx->use_mutex) {
            pthread_mutex_unlock(&ctx->lock);
        }

        seq++;
        struct timespec ts = { 0, 500000 }; /* 0.5 ms */
        nanosleep(&ts, NULL);
    }
    return NULL;
}

static void run_demo_batch(bool baseline_mode, uint32_t num_packets) {
    int coid = name_open(IAQ_BROKER_NAME, 0);
    if (coid == -1) {
        fprintf(stderr, "[DEMO] name_open(%s) failed: %s\n", IAQ_BROKER_NAME, strerror(errno));
        return;
    }

    iaq_packet_t mode_pkt;
    broker_reply_t rep;
    memset(&mode_pkt, 0, sizeof(mode_pkt));
    mode_pkt.auth_token = IAQ_AUTH_TOKEN;
    mode_pkt.msg_type   = MSG_SET_MODE;
    mode_pkt.flags      = baseline_mode ? IAQ_FLAG_BASELINE : 0U;
    mode_pkt.crc32      = iaq_packet_crc32(&mode_pkt);
    MsgSend(coid, &mode_pkt, sizeof(mode_pkt), &rep, sizeof(rep));

    demo_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.use_mutex   = !baseline_mode;
    ctx.stop_writer = false;

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_INHERIT);
    pthread_mutex_init(&ctx.lock, &attr);
    pthread_mutexattr_destroy(&attr);

    ctx.shared_slot.auth_token = IAQ_AUTH_TOKEN;
    ctx.shared_slot.msg_type   = MSG_IAQ_SUBMIT;
    ctx.shared_slot.seq_num    = 1U;
    ctx.shared_slot.crc32      = iaq_packet_crc32(&ctx.shared_slot);

    pthread_t writer_tid;
    pthread_create(&writer_tid, NULL, demo_writer_thread, &ctx);

    printf("\n============================================================\n");
    printf(" SCENARIO 2 DEMO: %s (%u packets via QNX MsgSend)\n",
           baseline_mode ? "BEFORE [BASELINE - NO MUTEX / RACE CONDITION]"
                         : "AFTER  [QNX RESOLUTION - MUTEX + SYNC IPC]",
           num_packets);
    printf("============================================================\n");
    fflush(stdout);

    uint32_t sent = 0U, ok_cnt = 0U, crc_cnt = 0U, replay_cnt = 0U, auth_cnt = 0U;
    uint32_t last_sent_seq = 0U;

    while (sent < num_packets) {
        iaq_packet_t copy;

        if (ctx.use_mutex) {
            pthread_mutex_lock(&ctx.lock);
        }
        copy = ctx.shared_slot; /* Verbatim copy without recomputing crc32 */
        if (ctx.use_mutex) {
            pthread_mutex_unlock(&ctx.lock);
        }

        if (copy.seq_num == last_sent_seq) {
            sched_yield();
            continue;
        }
        last_sent_seq = copy.seq_num;

        if (MsgSend(coid, &copy, sizeof(copy), &rep, sizeof(rep)) == -1) {
            fprintf(stderr, "[DEMO] MsgSend failed: %s\n", strerror(errno));
            break;
        }

        sent++;
        if (rep.status == STATUS_OK)              ok_cnt++;
        else if (rep.status == STATUS_ERR_CRC)    crc_cnt++;
        else if (rep.status == STATUS_ERR_REPLAY) replay_cnt++;
        else if (rep.status == STATUS_ERR_AUTH)   auth_cnt++;
    }

    ctx.stop_writer = true;
    pthread_join(writer_tid, NULL);
    pthread_mutex_destroy(&ctx.lock);
    name_close(coid);

    printf("------------------------------------------------------------\n");
    printf(" RESULTS (%s):\n", baseline_mode ? "BEFORE / BASELINE" : "AFTER / QNX RESOLUTION");
    printf("   Packets Sent      : %u\n", sent);
    printf("   Accepted (OK)     : %u\n", ok_cnt);
    printf("   CRC Errors (Torn) : %u  %s\n", crc_cnt,
           (baseline_mode && crc_cnt > 0U) ? "<-- CONCURRENCY FAULT EXPOSED!"
           : (!baseline_mode && crc_cnt == 0U) ? "<-- FIXED (0 TORN READS)!" : "");
    printf("   Replay Errors     : %u\n", replay_cnt);
    printf("   Auth Errors       : %u\n", auth_cnt);
    printf("============================================================\n\n");
    fflush(stdout);
}

static void *demo_cli_thread(void *arg) {
    (void)arg;
    struct timespec ts = { 0, 200000000 }; /* 200 ms */
    nanosleep(&ts, NULL);

    printf("\n[DEMO MENU] Live Presentation Toggle (Member 3 - ipc_security_broker v2)\n");
    printf("  1 -> Run BEFORE (Baseline: Race Condition / Torn Reads)\n");
    printf("  2 -> Run AFTER  (QNX Resolution: Mutex + Synchronous IPC)\n");
    printf("  3 -> Run BOTH   (Side-by-side Before -> After)\n");
    printf("  q -> Quit\n");

    char line[32];
    while (g_running) {
        printf("\nSelect [1/2/3/q]: ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) {
            break;
        }
        if (line[0] == '1') {
            run_demo_batch(true, 200U);
        } else if (line[0] == '2') {
            run_demo_batch(false, 200U);
        } else if (line[0] == '3') {
            run_demo_batch(true, 200U);
            run_demo_batch(false, 200U);
        } else if (line[0] == 'q' || line[0] == 'Q') {
            g_running = 0;
            int coid = name_open(IAQ_BROKER_NAME, 0);
            if (coid != -1) {
                MsgSendPulse(coid, -1, _PULSE_CODE_MINAVAIL, 0);
                name_close(coid);
            }
            break;
        }
    }
    return NULL;
}

/* =========================================================================
 * Main Broker Event Loop (FR-IPC-01 .. FR-IPC-04)
 * ========================================================================= */
static void print_usage(const char *prog) {
    printf("Usage: %s [--mode=baseline|resolution] [--demo] [--quiet] [--log=<csv_path>]\n", prog);
    printf("  --mode=baseline    Start in Baseline mode\n");
    printf("  --mode=resolution  Start in QNX Resolution mode (default)\n");
    printf("  --demo             Launch interactive Before/After presentation toggle\n");
    printf("  --quiet            Suppress per-packet stdout logging (for trace capture)\n");
    printf("  --log=<path>       Write per-packet validation CSV log\n");
}

int main(int argc, char *argv[]) {
    bool demo_mode = false;
    const char *csv_path = NULL;
    broker_state_t state;
    memset(&state, 0, sizeof(state));
    state.baseline_mode = false;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--mode=baseline") == 0) {
            state.baseline_mode = true;
        } else if (strcmp(argv[i], "--mode=resolution") == 0) {
            state.baseline_mode = false;
        } else if (strcmp(argv[i], "--demo") == 0) {
            demo_mode = true;
        } else if (strcmp(argv[i], "--quiet") == 0) {
            state.quiet_mode = true;
        } else if (strncmp(argv[i], "--log=", 6) == 0) {
            csv_path = argv[i] + 6;
        } else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return EXIT_SUCCESS;
        }
    }

    if (csv_path != NULL) {
        state.csv_fp = fopen(csv_path, "w");
        if (state.csv_fp != NULL) {
            fprintf(state.csv_fp,
                    "timestamp_ns,seq_num,co2_ppm,pm25_ugm3,temp_c,humidity_pct,flags,status,crc_got,crc_exp,valid_cnt,crc_err,auth_err,replay_err\n");
        } else {
            fprintf(stderr, "[BROKER] Warning: could not open CSV log '%s': %s\n",
                    csv_path, strerror(errno));
        }
    }

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    configure_rt_core0();

    /* FR-IPC-01: Register named IPC channel */
    name_attach_t *attach = name_attach(NULL, IAQ_BROKER_NAME, 0);
    if (attach == NULL) {
        fprintf(stderr, "[BROKER] name_attach(%s) failed: %s\n",
                IAQ_BROKER_NAME, strerror(errno));
        if (state.csv_fp != NULL) {
            fclose(state.csv_fp);
        }
        return EXIT_FAILURE;
    }
    g_chid = attach->chid;

    printf("[BROKER v2] Attached channel '%s' (chid=%d, SCHED_FIFO P=%d, Core 0, mode=%s)\n",
           IAQ_BROKER_NAME, g_chid, IAQ_PRIO_BROKER,
           state.baseline_mode ? "BASELINE" : "RESOLUTION");
    fflush(stdout);

    pthread_t demo_tid;
    if (demo_mode) {
        pthread_create(&demo_tid, NULL, demo_cli_thread, NULL);
    }

    broker_msg_t msg;
    broker_reply_t reply;

    /* FR-IPC-02: Synchronous MsgReceive / MsgReply loop */
    while (g_running) {
        struct _msg_info info;
        int rcvid = MsgReceive(g_chid, &msg, sizeof(msg), &info);
        if (rcvid == -1) {
            if (errno == EINTR) {
                continue;
            }
            fprintf(stderr, "[BROKER] MsgReceive error: %s\n", strerror(errno));
            break;
        }

        if (rcvid == 0) {
            /* QNX System or Application Pulse */
            switch (msg.pulse.code) {
            case _PULSE_CODE_DISCONNECT:
                sub_remove_scoid(&state, msg.pulse.scoid);
                ConnectDetach(msg.pulse.scoid);
                break;
            case _PULSE_CODE_UNBLOCK:
                break;
            case IAQ_PULSE_ANOMALY_EVENT:
                sub_notify_all(&state);
                break;
            default:
                break;
            }
            continue;
        }

        /* Synchronous Message Dispatch */
        const iaq_packet_t *pkt = &msg.req.pkt;
        switch (pkt->msg_type) {
        case MSG_IAQ_SUBMIT: {
            uint32_t st = validate_and_accept(&state, pkt);
            fill_reply_stats(&state, &reply, st);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            break;
        }

        case MSG_IAQ_FETCH: {
            iaq_packet_t fetched;
            if (broker_dequeue(&state, &fetched)) {
                fill_reply_stats(&state, &reply, STATUS_OK);
                reply.latest_pkt = fetched;
            } else {
                fill_reply_stats(&state, &reply, STATUS_ERR_EMPTY);
            }
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            break;
        }

        case MSG_SUBSCRIBE_EVENT: {
            sub_register(&state, rcvid, info.scoid, &msg.req.event);
            fill_reply_stats(&state, &reply, STATUS_OK);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            break;
        }

        case MSG_SET_MODE: {
            state.baseline_mode = ((pkt->flags & IAQ_FLAG_BASELINE) != 0U);
            broker_reset_stats(&state);
            fill_reply_stats(&state, &reply, STATUS_OK);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            break;
        }

        default:
            fill_reply_stats(&state, &reply, STATUS_ERR_PARAM);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            break;
        }
    }

    if (demo_mode) {
        pthread_join(demo_tid, NULL);
    }

    printf("[BROKER v2] Shutting down. Summary: valid=%u, crc_err=%u, auth_err=%u, replay_err=%u\n",
           state.valid_count, state.crc_fail_count,
           state.auth_fail_count, state.replay_fail_count);

    if (state.csv_fp != NULL) {
        fclose(state.csv_fp);
    }
    name_detach(attach, 0);
    return EXIT_SUCCESS;
}
