/*
 * src/sensor_node/actuator.c
 * Member 2 (Tan) — Hard Real-Time Actuator & Safety Lead
 *
 * Implements:
 *   - FR-ACT-01: Deterministic HVAC & emergency alarm actuation (P=24, SCHED_FIFO)
 *   - FR-ACT-02: Soft comfort mode (Hum > 70% or Temp > 30C) & 3-sample hysteresis
 *   - FR-ACT-03: Dual-clock timing instrumentation (ClockCycles + CLOCK_MONOTONIC)
 *   - FR-ACT-04: PI toggle (PTHREAD_PRIO_INHERIT vs PTHREAD_PRIO_NONE / binary sem_t)
 *   - FR-ACT-05: Watchdog-safe pthread_cond_timedwait (CLOCK_MONOTONIC <= 100ms)
 *   - FR-ACT-06: Autonomous safety path (zero IPC dependency on broker/client)
 *   - NFR-04:    Deferred logging (zero printf/file I/O in critical sections or t0->t2)
 */

#include "sensor_node_ctx.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/neutrino.h>
#include <sys/syspage.h>
#include <time.h>

/* =========================================================================
 * Core 0 Pinning & Monotonic Clock Helpers
 * ========================================================================= */
int iaq_pin_to_core0(void) {
    unsigned int runmask = 0x1U; /* CPU Core 0 */
    if (ThreadCtl(_NTO_TCTL_RUNMASK, (void *)(uintptr_t)runmask) == -1) {
        return -1;
    }
    return 0;
}

uint64_t iaq_monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ((uint64_t)ts.tv_sec * 1000000000ULL) + (uint64_t)ts.tv_nsec;
}

/* =========================================================================
 * Synchronization Wrapper (FR-ACT-04: PI vs No-PI / Binary Semaphore)
 * ========================================================================= */
int iaq_sync_init(iaq_sync_lock_t *lock, sync_proto_t proto) {
    if (!lock) {
        return EINVAL;
    }
    memset(lock, 0, sizeof(*lock));
    lock->proto = proto;

    if (proto == SYNC_PROTO_UNLOCKED) {
        lock->initialized = true;
        return 0;
    }

    if (proto == SYNC_PROTO_BINARY_SEM) {
        if (sem_init(&lock->sem, 0, 1) != 0) {
            return errno;
        }
        lock->initialized = true;
        return 0;
    }

    pthread_mutexattr_t attr;
    int rc = pthread_mutexattr_init(&attr);
    if (rc != 0) {
        return rc;
    }

    int protocol = (proto == SYNC_PROTO_PI_MUTEX)
                       ? PTHREAD_PRIO_INHERIT
                       : PTHREAD_PRIO_NONE;
    rc = pthread_mutexattr_setprotocol(&attr, protocol);
    if (rc != 0) {
        pthread_mutexattr_destroy(&attr);
        return rc;
    }

    rc = pthread_mutex_init(&lock->mutex, &attr);
    pthread_mutexattr_destroy(&attr);
    if (rc != 0) {
        return rc;
    }

    lock->initialized = true;
    return 0;
}

void iaq_sync_destroy(iaq_sync_lock_t *lock) {
    if (!lock || !lock->initialized) {
        return;
    }
    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        sem_destroy(&lock->sem);
    } else if (lock->proto == SYNC_PROTO_PI_MUTEX ||
               lock->proto == SYNC_PROTO_NONE_MUTEX) {
        pthread_mutex_destroy(&lock->mutex);
    }
    lock->initialized = false;
}

int iaq_sync_lock(iaq_sync_lock_t *lock) {
    if (!lock || !lock->initialized || lock->proto == SYNC_PROTO_UNLOCKED) {
        return 0;
    }
    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        int rc;
        do {
            rc = sem_wait(&lock->sem);
        } while (rc == -1 && errno == EINTR);
        return (rc == 0) ? 0 : errno;
    }
    return pthread_mutex_lock(&lock->mutex);
}

int iaq_sync_unlock(iaq_sync_lock_t *lock) {
    if (!lock || !lock->initialized || lock->proto == SYNC_PROTO_UNLOCKED) {
        return 0;
    }
    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        return (sem_post(&lock->sem) == 0) ? 0 : errno;
    }
    return pthread_mutex_unlock(&lock->mutex);
}

/* =========================================================================
 * Process 1 Shared Context Init & Teardown
 * ========================================================================= */
int sensor_node_ctx_init(sensor_node_ctx_t *ctx, run_mode_t mode, sync_proto_t proto) {
    if (!ctx) {
        return EINVAL;
    }
    memset(ctx, 0, sizeof(*ctx));
    ctx->running        = 1;
    ctx->run_mode       = mode;
    ctx->pin_core0      = true;
    ctx->hvac_mode      = HVAC_OFF;
    ctx->alarm_state    = ALARM_OFF;
    ctx->cycles_per_sec = SYSPAGE_ENTRY(qtime)->cycles_per_sec;
    atomic_init(&ctx->failsafe_active, false);

    for (int i = 0; i < WD_THR_COUNT; ++i) {
        atomic_init(&ctx->heartbeats[i], 0);
        atomic_init(&ctx->wd_monitor_mask[i], false);
    }

    int rc = iaq_sync_init(&ctx->state_lock, proto);
    if (rc != 0) {
        return rc;
    }

    pthread_mutexattr_t mattr;
    pthread_mutexattr_init(&mattr);
    pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_INHERIT);
    rc = pthread_mutex_init(&ctx->wake_mutex, &mattr);
    pthread_mutexattr_destroy(&mattr);
    if (rc != 0) {
        iaq_sync_destroy(&ctx->state_lock);
        return rc;
    }

    pthread_condattr_t cattr;
    pthread_condattr_init(&cattr);
    pthread_condattr_setclock(&cattr, CLOCK_MONOTONIC);
    rc = pthread_cond_init(&ctx->wake_cond, &cattr);
    pthread_condattr_destroy(&cattr);
    if (rc != 0) {
        pthread_mutex_destroy(&ctx->wake_mutex);
        iaq_sync_destroy(&ctx->state_lock);
        return rc;
    }

    sem_init(&ctx->sem_med_start, 0, 0);
    sem_init(&ctx->sem_cycle_done, 0, 0);
    return 0;
}

void sensor_node_ctx_destroy(sensor_node_ctx_t *ctx) {
    if (!ctx) {
        return;
    }
    sem_destroy(&ctx->sem_cycle_done);
    sem_destroy(&ctx->sem_med_start);
    pthread_cond_destroy(&ctx->wake_cond);
    pthread_mutex_destroy(&ctx->wake_mutex);
    iaq_sync_destroy(&ctx->state_lock);
}

/* =========================================================================
 * Edge-Triggered Anomaly Wakeup Helper
 * ========================================================================= */
void actuator_signal_anomaly(sensor_node_ctx_t *ctx, uint32_t cycle_id,
                             uint64_t t0_cycles, uint64_t t0_ns) {
    pthread_mutex_lock(&ctx->wake_mutex);
    ctx->anomaly_pending   = true;
    ctx->pending_cycle_id  = cycle_id;
    ctx->pending_t0_cycles = t0_cycles;
    ctx->pending_t0_ns     = t0_ns;
    pthread_cond_signal(&ctx->wake_cond);
    pthread_mutex_unlock(&ctx->wake_mutex);
}

/* =========================================================================
 * Hard Real-Time Actuator Control Thread (tau_1, P=24, SCHED_FIFO, D<=10ms)
 * ========================================================================= */
void *actuator_ctrl_thr(void *arg) {
    sensor_node_ctx_t *ctx = (sensor_node_ctx_t *)arg;

    if (ctx->pin_core0) {
        iaq_pin_to_core0();
    }

    const double us_per_cycle = (ctx->cycles_per_sec > 0)
                                    ? (1e6 / (double)ctx->cycles_per_sec)
                                    : 0.0;

    while (ctx->running) {
        struct timespec abs_timeout;
        clock_gettime(CLOCK_MONOTONIC, &abs_timeout);
        abs_timeout.tv_nsec += (long)IAQ_ACTUATOR_WAIT_MS * 1000000L;
        if (abs_timeout.tv_nsec >= 1000000000L) {
            abs_timeout.tv_sec  += 1;
            abs_timeout.tv_nsec -= 1000000000L;
        }

        pthread_mutex_lock(&ctx->wake_mutex);
        while (ctx->running && !ctx->anomaly_pending) {
            int wait_rc = pthread_cond_timedwait(&ctx->wake_cond,
                                                 &ctx->wake_mutex,
                                                 &abs_timeout);
            /* Always refresh heartbeat on timeout or wakeup (FR-ACT-05) */
            atomic_fetch_add(&ctx->heartbeats[WD_THR_ACTUATOR], 1);
            if (wait_rc == ETIMEDOUT) {
                break;
            }
        }

        if (!ctx->running) {
            pthread_mutex_unlock(&ctx->wake_mutex);
            break;
        }

        if (!ctx->anomaly_pending) {
            pthread_mutex_unlock(&ctx->wake_mutex);
            continue;
        }

        /* Capture wakeup timestamp t1 (FR-ACT-03) */
        const uint64_t t1_cycles = ClockCycles();
        const uint64_t t1_ns     = iaq_monotonic_ns();
        const uint32_t cycle_id  = ctx->pending_cycle_id;
        const uint64_t t0_cycles = ctx->pending_t0_cycles;
        const uint64_t t0_ns     = ctx->pending_t0_ns;
        ctx->anomaly_pending     = false;
        pthread_mutex_unlock(&ctx->wake_mutex);

        /* Refresh heartbeat on anomaly wakeup */
        atomic_fetch_add(&ctx->heartbeats[WD_THR_ACTUATOR], 1);

        /* Acquire shared buffer/state lock (PI contention point in Scenario 1) */
        iaq_sync_lock(&ctx->state_lock);
        const iaq_packet_t snapshot = ctx->latest_state;
        iaq_sync_unlock(&ctx->state_lock);

        /* Deterministic safety, hysteresis & comfort evaluation (FR-ACT-01/02) */
        const bool hard_breach = (snapshot.co2_ppm > IAQ_CO2_ALERT_PPM) ||
                                 (snapshot.pm25_ugm3 > IAQ_PM25_ALERT_UGM3);
        const bool below_clear = (snapshot.co2_ppm < IAQ_CO2_CLEAR_PPM) &&
                                 (snapshot.pm25_ugm3 < IAQ_PM25_CLEAR_UGM3);
        const bool comfort_req = (snapshot.humidity_pct > IAQ_HUMIDITY_COMFORT_PCT) ||
                                 (snapshot.temp_c > IAQ_TEMP_COMFORT_C);

        if (hard_breach) {
            ctx->hvac_mode    = HVAC_EMERGENCY_MAX;
            ctx->alarm_state  = ALARM_ON;
            ctx->clear_streak = 0;
        } else {
            if (ctx->alarm_state == ALARM_ON) {
                if (below_clear) {
                    ctx->clear_streak++;
                    if (ctx->clear_streak >= IAQ_HYSTERESIS_CLEAR_COUNT) {
                        ctx->alarm_state  = ALARM_OFF;
                        ctx->clear_streak = 0;
                    }
                } else {
                    ctx->clear_streak = 0;
                }
            }

            if (ctx->alarm_state == ALARM_ON) {
                /* Hold emergency ventilation until hysteresis clears */
                ctx->hvac_mode = HVAC_EMERGENCY_MAX;
            } else if (atomic_load(&ctx->failsafe_active)) {
                /* Watchdog fail-safe overrides normal OFF */
                ctx->hvac_mode = HVAC_FAILSAFE_ON;
            } else if (comfort_req) {
                ctx->hvac_mode = HVAC_COMFORT_LOW;
            } else {
                ctx->hvac_mode = HVAC_OFF;
            }
        }

        /* Capture actuation completion timestamp t2 (FR-ACT-03) */
        const uint64_t t2_cycles = ClockCycles();
        const uint64_t t2_ns     = iaq_monotonic_ns();

        /* Store deferred timing record in RAM (NO printf/file I/O here!) */
        if (ctx->timing_count < IAQ_MAX_TIMING_RECORDS) {
            actuator_timing_record_t *rec = &ctx->timing_records[ctx->timing_count++];
            rec->cycle_id     = cycle_id;
            rec->t0_cycles    = t0_cycles;
            rec->t1_cycles    = t1_cycles;
            rec->t2_cycles    = t2_cycles;
            rec->t0_ns        = t0_ns;
            rec->t1_ns        = t1_ns;
            rec->t2_ns        = t2_ns;
            rec->c1_cycles_us = (double)(t2_cycles - t1_cycles) * us_per_cycle;
            rec->r1_cycles_us = (double)(t2_cycles - t0_cycles) * us_per_cycle;
            rec->c1_mono_us   = (double)(t2_ns - t1_ns) / 1000.0;
            rec->r1_mono_us   = (double)(t2_ns - t0_ns) / 1000.0;
            rec->deadline_pass = (rec->r1_cycles_us <= (double)IAQ_ACTUATOR_DEADLINE_US) &&
                                 (rec->r1_mono_us   <= (double)IAQ_ACTUATOR_DEADLINE_US);
            rec->hvac_mode    = ctx->hvac_mode;
            rec->alarm_state  = ctx->alarm_state;

            if (!rec->deadline_pass) {
                ctx->deadline_misses++;
            }
        }

        /* Notify test harness that this actuation cycle completed */
        sem_post(&ctx->sem_cycle_done);
    }

    return NULL;
}

/* =========================================================================
 * Deferred Reporting & CSV Export (called OUTSIDE hot path)
 * ========================================================================= */
const char *hvac_mode_str(hvac_mode_t mode) {
    switch (mode) {
        case HVAC_OFF:           return "OFF";
        case HVAC_COMFORT_LOW:   return "COMFORT_LOW";
        case HVAC_MEDIUM:        return "MEDIUM";
        case HVAC_EMERGENCY_MAX: return "EMERGENCY_MAX";
        case HVAC_FAILSAFE_ON:   return "FAILSAFE_ON";
        default:                 return "UNKNOWN";
    }
}

int actuator_write_csv(const sensor_node_ctx_t *ctx, const char *filepath) {
    if (!ctx || !filepath) {
        return -1;
    }
    FILE *fp = fopen(filepath, "w");
    if (!fp) {
        return -1;
    }

    fprintf(fp,
            "cycle,mode,c1_cycles_us,r1_cycles_us,c1_mono_us,r1_mono_us,"
            "deadline_pass,hvac_mode,alarm\n");

    const char *mode_str = (ctx->run_mode == RUN_MODE_BASELINE)
                               ? "BASELINE"
                               : "RESOLUTION";

    for (uint32_t i = 0; i < ctx->timing_count; ++i) {
        const actuator_timing_record_t *r = &ctx->timing_records[i];
        fprintf(fp, "%u,%s,%.2f,%.2f,%.2f,%.2f,%s,%s,%s\n",
                r->cycle_id,
                mode_str,
                r->c1_cycles_us,
                r->r1_cycles_us,
                r->c1_mono_us,
                r->r1_mono_us,
                r->deadline_pass ? "PASS" : "MISS",
                hvac_mode_str(r->hvac_mode),
                (r->alarm_state == ALARM_ON) ? "ON" : "OFF");
    }

    fclose(fp);
    return 0;
}

void actuator_print_summary(const sensor_node_ctx_t *ctx, const char *label) {
    if (!ctx || ctx->timing_count == 0) {
        printf("[%s] No actuator timing records captured.\n", label ? label : "ACTUATOR");
        return;
    }

    double min_r1_cyc = 1e12, max_r1_cyc = 0.0, sum_r1_cyc = 0.0;
    double min_r1_mon = 1e12, max_r1_mon = 0.0, sum_r1_mon = 0.0;
    double max_c1_cyc = 0.0;

    for (uint32_t i = 0; i < ctx->timing_count; ++i) {
        const actuator_timing_record_t *r = &ctx->timing_records[i];
        if (r->r1_cycles_us < min_r1_cyc) min_r1_cyc = r->r1_cycles_us;
        if (r->r1_cycles_us > max_r1_cyc) max_r1_cyc = r->r1_cycles_us;
        sum_r1_cyc += r->r1_cycles_us;

        if (r->r1_mono_us < min_r1_mon) min_r1_mon = r->r1_mono_us;
        if (r->r1_mono_us > max_r1_mon) max_r1_mon = r->r1_mono_us;
        sum_r1_mon += r->r1_mono_us;

        if (r->c1_cycles_us > max_c1_cyc) max_c1_cyc = r->c1_cycles_us;
    }

    const uint32_t passed = ctx->timing_count - ctx->deadline_misses;
    printf("\n=== [%s] Actuator Timing Summary ===\n", label ? label : "ACTUATOR");
    printf("  Mode           : %s (sync_proto=%d)\n",
           (ctx->run_mode == RUN_MODE_BASELINE) ? "BASELINE" : "RESOLUTION",
           (int)ctx->state_lock.proto);
    printf("  Cycles         : %u | Passed (<=10ms): %u | Missed: %u\n",
           ctx->timing_count, passed, ctx->deadline_misses);
    printf("  R1 (ClockCyc)  : min=%.2f us | avg=%.2f us | max=%.2f us (%.3f ms)\n",
           min_r1_cyc, sum_r1_cyc / (double)ctx->timing_count, max_r1_cyc, max_r1_cyc / 1000.0);
    printf("  R1 (MONOTONIC) : min=%.2f us | avg=%.2f us | max=%.2f us (%.3f ms)\n",
           min_r1_mon, sum_r1_mon / (double)ctx->timing_count, max_r1_mon, max_r1_mon / 1000.0);
    printf("  WCET C1 (max)  : %.2f us (%.3f ms)\n", max_c1_cyc, max_c1_cyc / 1000.0);
}
