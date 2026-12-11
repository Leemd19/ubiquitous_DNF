/*
 * src/sensor_node/local_drain.c
 * Process 1 (sensor_node) Low-Priority Ring-Buffer Drain & IPC Forwarder Thread
 * (tau_7: local_drain_thr, SCHED_FIFO, P = 10, T = 100 ms, B_1 <= 2.0 ms).
 *
 * Owner: Lee Ming Da (Member 4 — Analytics, Offloader & Fault-Injection Lead)
 *
 * Implements REQUIREMENTS.md:
 *   - §2.2 (Option A [MUST]): Intra-process low-priority thread (P=10) contending
 *     directly on ctx->state_lock with actuator_ctrl_thr (P=24) and sensors (P=14..16).
 *   - §4.1 / FR-SEN-02: Drift-free 100 ms periodic execution driven by
 *     timer_create(CLOCK_MONOTONIC, ...) + timer_settime() delivering QNX pulses.
 *   - §6.1 (Scenario 1 — Deterministic Priority Inversion): Acquires state_lock,
 *     optionally posts sem_med_start when PI trigger is armed, and bounds lock
 *     hold strictly to <= 2.0 ms (default ~1.5 ms) before unlocking.
 *   - §6.2 (Scenario 2 — Producer-Consumer CRC Rule): Copies iaq_packet_t slots
 *     VERBATIM (including producer-computed crc32, WITHOUT recomputing crc32)
 *     inside/under the active sync protocol, releases state_lock, and forwards
 *     packets synchronously via MsgSend(MSG_IAQ_SUBMIT) to ipc_security_broker.
 *   - FR-ACT-06 (Autonomous Safety Path Independence): Never holds state_lock
 *     across name_open() or MsgSend(); gracefully tolerates broker absence/crash.
 *   - NFR-04 (Non-Perturbing Logging): Zero printf/file I/O inside critical section.
 */

#include "iaq_protocol.h"
#include "sensor_node_ctx.h"

#include <errno.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>
#include <time.h>
#include <unistd.h>

#define LOCAL_DRAIN_PERIOD_MS       100L
#define LOCAL_DRAIN_MAX_HOLD_MS     1.8   /* Strictly <= 2.0 ms (B_1 bound) */
#define LOCAL_DRAIN_DEFAULT_PI_MS   1.5   /* ~1.5 ms per REQUIREMENTS.md §6.1 */
#define PULSE_DRAIN_TICK            0x21
#define PULSE_DRAIN_QUIT            0x22

/* Module-scoped runtime state (isolated to local_drain.c) */
static iaq_rb_pop_fn_t     g_rb_pop_fn     = NULL;
static atomic_bool         g_pi_armed      = false;
static double              g_pi_hold_ms    = LOCAL_DRAIN_DEFAULT_PI_MS;
static atomic_int          g_self_coid     = -1;
static local_drain_stats_t g_stats;

/*
 * Local monotonic clock & bounded spin helpers (kept static so local_drain.o
 * has zero link coupling to internal static helpers in other sensor_node files).
 */
static uint64_t drain_now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void drain_bounded_work_ms(double hold_ms) {
    if (hold_ms <= 0.0) {
        return;
    }
    if (hold_ms > LOCAL_DRAIN_MAX_HOLD_MS) {
        hold_ms = LOCAL_DRAIN_MAX_HOLD_MS; /* Enforce B_1 <= 2.0 ms invariant */
    }
    uint64_t end_ns = drain_now_ns() + (uint64_t)(hold_ms * 1000000.0);
    volatile uint64_t acc = 0;
    while (drain_now_ns() < end_ns) {
        acc++;
    }
    (void)acc;
}

static void drain_pin_core0(void) {
    unsigned runmask = 0x1U;
    ThreadCtl(_NTO_TCTL_RUNMASK, (void *)(uintptr_t)runmask);
}

static int interpret_broker_status(int msg_rc, const iaq_broker_reply_t *rep) {
    if (msg_rc < 0) {
        return -1;
    }
    if (msg_rc > 0 && msg_rc <= STATUS_ERR_PARAM) {
        return msg_rc;
    }
    if (rep->status != 0 && rep->status <= STATUS_ERR_PARAM) {
        return (int)rep->status;
    }
    uint32_t word0 = 0;
    memcpy(&word0, rep, sizeof(word0));
    if (rep->latest_pkt.seq_num == 0 && rep->latest_pkt.auth_token == 0 &&
        word0 <= STATUS_ERR_PARAM) {
        return (int)word0;
    }
    return STATUS_OK;
}

/* =========================================================================
 * Public Configuration & Telemetry Summary Hooks
 * ========================================================================= */
void local_drain_set_pop_fn(iaq_rb_pop_fn_t fn) {
    g_rb_pop_fn = fn;
}

void local_drain_arm_pi_trigger(bool enable, double hold_ms) {
    if (hold_ms > 0.0 && hold_ms <= LOCAL_DRAIN_MAX_HOLD_MS) {
        g_pi_hold_ms = hold_ms;
    } else {
        g_pi_hold_ms = LOCAL_DRAIN_DEFAULT_PI_MS;
    }
    atomic_store(&g_pi_armed, enable);
}

void local_drain_wake_shutdown(void) {
    int coid = atomic_load(&g_self_coid);
    if (coid >= 0) {
        MsgSendPulse(coid, IAQ_PRIO_LOCAL_DRAIN, PULSE_DRAIN_QUIT, 0);
    }
}

void local_drain_get_stats(local_drain_stats_t *out_stats) {
    if (out_stats) {
        *out_stats = g_stats;
    }
}

void local_drain_print_summary(void) {
    printf("\n--- [local_drain_thr (tau_7, P=%d, T=%ldms) Summary] ---\n",
           IAQ_PRIO_LOCAL_DRAIN, LOCAL_DRAIN_PERIOD_MS);
    printf("  Periodic ticks       : %u\n", g_stats.ticks);
    printf("  Drained packets      : %u\n", g_stats.drained_packets);
    printf("  Broker STATUS_OK     : %u\n", g_stats.ipc_ok_count);
    printf("  Broker CRC errors    : %u\n", g_stats.ipc_crc_err_count);
    printf("  Broker Auth errors   : %u\n", g_stats.ipc_auth_err_count);
    printf("  Broker Replay errors : %u\n", g_stats.ipc_replay_err_count);
    printf("  Broker offline drops : %u (local safety path unaffected)\n",
           g_stats.broker_offline_drops);
}

/* =========================================================================
 * Critical-Section Lock/Unlock Wrapper (compatible with sensor_node_ctx_t)
 * Uses iaq_sync_lock/unlock when linked with actuator.c; weak fallback
 * ensures standalone unit-test linkability if needed.
 * ========================================================================= */
__attribute__((weak)) int iaq_sync_lock(iaq_sync_lock_t *lock) {
    if (!lock || !lock->initialized) {
        return 0;
    }
    switch (lock->proto) {
        case SYNC_PROTO_PI_MUTEX:
        case SYNC_PROTO_NONE_MUTEX:
            return pthread_mutex_lock(&lock->mutex);
        case SYNC_PROTO_BINARY_SEM:
            return sem_wait(&lock->sem);
        case SYNC_PROTO_UNLOCKED:
        default:
            return 0;
    }
}

__attribute__((weak)) int iaq_sync_unlock(iaq_sync_lock_t *lock) {
    if (!lock || !lock->initialized) {
        return 0;
    }
    switch (lock->proto) {
        case SYNC_PROTO_PI_MUTEX:
        case SYNC_PROTO_NONE_MUTEX:
            return pthread_mutex_unlock(&lock->mutex);
        case SYNC_PROTO_BINARY_SEM:
            return sem_post(&lock->sem);
        case SYNC_PROTO_UNLOCKED:
        default:
            return 0;
    }
}

/* =========================================================================
 * Thread Entry Point: local_drain_thr (tau_7, P=10, T=100 ms)
 * ========================================================================= */
void *local_drain_thr(void *arg) {
    sensor_node_ctx_t *ctx = (sensor_node_ctx_t *)arg;
    if (!ctx) {
        return NULL;
    }

    memset(&g_stats, 0, sizeof(g_stats));
    if (ctx->pin_core0) {
        drain_pin_core0();
    }

    /* Setup private channel + CLOCK_MONOTONIC periodic timer (100 ms) */
    int chid = ChannelCreate(0);
    if (chid < 0) {
        return NULL;
    }
    int self_coid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    if (self_coid < 0) {
        ChannelDestroy(chid);
        return NULL;
    }
    atomic_store(&g_self_coid, self_coid);

    timer_t timer_id = (timer_t)-1;
    struct sigevent tev;
    SIGEV_PULSE_INIT(&tev, self_coid, IAQ_PRIO_LOCAL_DRAIN, PULSE_DRAIN_TICK, 0);
    if (timer_create(CLOCK_MONOTONIC, &tev, &timer_id) != 0) {
        atomic_store(&g_self_coid, -1);
        ConnectDetach(self_coid);
        ChannelDestroy(chid);
        return NULL;
    }

    struct itimerspec its;
    its.it_value.tv_sec     = 0;
    its.it_value.tv_nsec    = LOCAL_DRAIN_PERIOD_MS * 1000000L;
    its.it_interval.tv_sec  = 0;
    its.it_interval.tv_nsec = LOCAL_DRAIN_PERIOD_MS * 1000000L;
    timer_settime(timer_id, 0, &its, NULL);

    int      broker_coid   = -1;
    uint32_t last_seen_seq = 0;
    iaq_packet_t batch[IAQ_RING_BUFFER_CAPACITY];

    while (ctx->running) {
        struct _pulse pulse;
        int rcvid = MsgReceivePulse(chid, &pulse, sizeof(pulse), NULL);
        if (rcvid == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (!ctx->running || pulse.code == PULSE_DRAIN_QUIT) {
            break;
        }
        if (pulse.code != PULSE_DRAIN_TICK) {
            continue;
        }

        g_stats.ticks++;
        uint32_t batch_count = 0;

        /* -----------------------------------------------------------------
         * CRITICAL SECTION START (Bounded B_1 <= 2.0 ms; zero I/O or IPC!)
         * In Scenario 2 Baseline (SYNC_PROTO_UNLOCKED), iaq_sync_lock is a
         * deliberate no-op so torn reads pass verbatim to ipc_security_broker.
         * ----------------------------------------------------------------- */
        iaq_sync_lock(&ctx->state_lock);

        if (atomic_exchange(&g_pi_armed, false)) {
            /* Deterministic Scenario 1 overlap: wake medium-prio tau_4 while
             * holding state_lock, then perform ~1.5 ms bounded buffer work. */
            sem_post(&ctx->sem_med_start);
            drain_bounded_work_ms(g_pi_hold_ms);
        }

        if (g_rb_pop_fn != NULL) {
            while (batch_count < IAQ_RING_BUFFER_CAPACITY &&
                   g_rb_pop_fn(ctx, &batch[batch_count]) == 0) {
                /* Verbatim copy from ring buffer slot — DO NOT touch crc32! */
                batch_count++;
            }
        } else {
            /* Fallback verbatim snapshot of ctx->latest_state when new data arrives
             * (or unconditional read in unlocked race baseline to expose torn writes). */
            if (ctx->latest_state.seq_num != 0 &&
                (ctx->latest_state.seq_num != last_seen_seq ||
                 ctx->state_lock.proto == SYNC_PROTO_UNLOCKED)) {
                memcpy(&batch[0], &ctx->latest_state, sizeof(iaq_packet_t));
                last_seen_seq = batch[0].seq_num;
                batch_count   = 1U;
            }
        }

        iaq_sync_unlock(&ctx->state_lock);
        /* -----------------------------------------------------------------
         * CRITICAL SECTION END — Safe to perform QNX IPC outside state_lock
         * ----------------------------------------------------------------- */

        if (batch_count == 0) {
            continue;
        }
        g_stats.drained_packets += batch_count;

        /* Lazy non-blocking connect to ipc_security_broker (FR-ACT-06 autonomy) */
        if (broker_coid < 0) {
            broker_coid = name_open(IAQ_BROKER_NAME, 0);
        }
        if (broker_coid < 0) {
            g_stats.broker_offline_drops += batch_count;
            continue;
        }

        for (uint32_t i = 0; i < batch_count && ctx->running; ++i) {
            /* Preserve producer's verbatim payload & crc32! Only ensure msg_type
             * is MSG_IAQ_SUBMIT if the producer left msg_type unset, WITHOUT
             * recomputing crc32 (producers set msg_type = MSG_IAQ_SUBMIT before CRC). */
            iaq_broker_reply_t rep;
            memset(&rep, 0, sizeof(rep));

            int rc = MsgSend(broker_coid, &batch[i], sizeof(iaq_packet_t),
                             &rep, sizeof(rep));
            if (rc == -1) {
                if (errno == EBADF || errno == ESRCH || errno == ENOSYS) {
                    name_close(broker_coid);
                    broker_coid = -1;
                }
                g_stats.broker_offline_drops += (batch_count - i);
                break;
            }

            int st = interpret_broker_status(rc, &rep);
            switch (st) {
                case STATUS_OK:
                    g_stats.ipc_ok_count++;
                    break;
                case STATUS_ERR_CRC:
                    g_stats.ipc_crc_err_count++;
                    break;
                case STATUS_ERR_AUTH:
                    g_stats.ipc_auth_err_count++;
                    break;
                case STATUS_ERR_REPLAY:
                    g_stats.ipc_replay_err_count++;
                    break;
                default:
                    break;
            }
        }
    }

    /* Clean NFR-03 teardown */
    atomic_store(&g_self_coid, -1);
    timer_delete(timer_id);
    if (broker_coid >= 0) {
        name_close(broker_coid);
        broker_coid = -1;
    }
    ConnectDetach(self_coid);
    ChannelDestroy(chid);
    return NULL;
}
