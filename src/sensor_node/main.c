/*
 * src/sensor_node/main.c
 * Process 1 (sensor_node) entry point, CLI flags, SIGINT/SIGTERM teardown,
 * and deterministic verification harness for TC-01, TC-02, TC-06, TC-07.
 *
 * Shared hot-spot file: keep changes minimal and additive as Gan (sensors.c,
 * filter.c, ring_buffer.c) and Lee (local_drain.c) integrate their modules.
 */

#include "iaq_protocol.h"
#include "sensor_node_ctx.h"

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/neutrino.h>
#include <time.h>
#include <unistd.h>

static sensor_node_ctx_t *g_ctx = NULL;

static void handle_signal(int sig) {
    (void)sig;
    if (g_ctx) {
        g_ctx->running = 0;
    }
}

/* Busy-wait helper (monotonic ns) — used ONLY in synthetic fault loops */
static void busy_spin_ms(double ms) {
    uint64_t end_ns = iaq_monotonic_ns() + (uint64_t)(ms * 1e6);
    volatile uint64_t spin = 0;
    while (iaq_monotonic_ns() < end_ns) {
        spin++;
    }
    (void)spin;
}

static int spawn_rt_thread(pthread_t *tid, int priority,
                           void *(*fn)(void *), void *arg) {
    pthread_attr_t attr;
    struct sched_param param;

    pthread_attr_init(&attr);
    pthread_attr_setinheritsched(&attr, PTHREAD_EXPLICIT_SCHED);
    pthread_attr_setschedpolicy(&attr, SCHED_FIFO);
    memset(&param, 0, sizeof(param));
    param.sched_priority = priority;
    pthread_attr_setschedparam(&attr, &param);

    int rc = pthread_create(tid, &attr, fn, arg);
    pthread_attr_destroy(&attr);
    return rc;
}

/* =========================================================================
 * Scenario 1 (TC-01 / TC-02): Deterministic Priority Inversion Harness
 *   tau_7 (P=10, low):    acquires state_lock, posts sem_med_start, holds ~1.5ms
 *   tau_4 (P=16, med):    wakes on sem_med_start, signals tau_1, spins 20ms OUTSIDE lock
 *   tau_1 (P=24, high):   actuator_ctrl_thr wakes and contends on state_lock
 * ========================================================================= */
typedef struct {
    sensor_node_ctx_t *ctx;
    uint32_t           cycles;
    double             low_hold_ms;
    double             med_burst_ms;
} pi_test_args_t;

static void *pi_low_thr(void *arg) {
    pi_test_args_t *args = (pi_test_args_t *)arg;
    sensor_node_ctx_t *ctx = args->ctx;
    iaq_pin_to_core0();

    for (uint32_t c = 1; c <= args->cycles && ctx->running; ++c) {
        /* Acquire shared buffer lock (tau_7, P=10) */
        iaq_sync_lock(&ctx->state_lock);

        /* Release medium-priority thread (tau_4, P=16) while holding lock */
        sem_post(&ctx->sem_med_start);

        /* Hold shared buffer lock for ~1.5 ms (bounded B_1 <= 2.0 ms) */
        busy_spin_ms(args->low_hold_ms);

        iaq_sync_unlock(&ctx->state_lock);

        /* Wait until tau_1 completes actuation before starting next cycle */
        sem_wait(&ctx->sem_cycle_done);

        /* Brief gap between cycles (5 ms) */
        struct timespec gap = {0, 5000000L};
        nanosleep(&gap, NULL);
    }

    return NULL;
}

static void *pi_med_thr(void *arg) {
    pi_test_args_t *args = (pi_test_args_t *)arg;
    sensor_node_ctx_t *ctx = args->ctx;
    iaq_pin_to_core0();

    for (uint32_t c = 1; c <= args->cycles && ctx->running; ++c) {
        /* Wait until low-prio thread holds state_lock */
        sem_wait(&ctx->sem_med_start);
        if (!ctx->running) {
            break;
        }

        /* Capture breach detection t0 and wake high-prio actuator_ctrl_thr */
        uint64_t t0_cycles = ClockCycles();
        uint64_t t0_ns     = iaq_monotonic_ns();
        actuator_signal_anomaly(ctx, c, t0_cycles, t0_ns);

        /* Execute mutex-free 20 ms CPU burst OUTSIDE state_lock */
        busy_spin_ms(args->med_burst_ms);
    }

    return NULL;
}

static int run_pi_test(run_mode_t mode, sync_proto_t proto, uint32_t cycles,
                       const char *csv_path) {
    sensor_node_ctx_t ctx;
    int rc = sensor_node_ctx_init(&ctx, mode, proto);
    if (rc != 0) {
        fprintf(stderr, "ERROR: sensor_node_ctx_init failed (rc=%d: %s)\n",
                rc, strerror(rc));
        return 1;
    }
    g_ctx = &ctx;

    /* Populate a valid hard-breach snapshot (CO2 = 1450 ppm > 1000 ppm) */
    memset(&ctx.latest_state, 0, sizeof(ctx.latest_state));
    ctx.latest_state.timestamp_ns = iaq_monotonic_ns();
    ctx.latest_state.seq_num      = 1;
    ctx.latest_state.co2_ppm      = 1450.0f;
    ctx.latest_state.pm25_ugm3    = 18.0f;
    ctx.latest_state.temp_c       = 25.0f;
    ctx.latest_state.humidity_pct = 55.0f;
    ctx.latest_state.auth_token   = IAQ_AUTH_TOKEN;
    ctx.latest_state.msg_type     = MSG_IAQ_SUBMIT;
    ctx.latest_state.flags        = IAQ_FLAG_CO2_ALERT;
    ctx.latest_state.crc32        = iaq_packet_crc32(&ctx.latest_state);

    pthread_t thr_act, thr_low, thr_med;
    if (spawn_rt_thread(&thr_act, IAQ_PRIO_ACTUATOR, actuator_ctrl_thr, &ctx) != 0) {
        fprintf(stderr, "ERROR: failed to spawn actuator_ctrl_thr\n");
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }

    /* Give actuator_ctrl_thr a moment to enter pthread_cond_timedwait */
    struct timespec settle = {0, 20000000L};
    nanosleep(&settle, NULL);

    pi_test_args_t args = {
        .ctx          = &ctx,
        .cycles       = cycles,
        .low_hold_ms  = 1.5,
        .med_burst_ms = 20.0
    };

    if (spawn_rt_thread(&thr_med, IAQ_PRIO_CO2, pi_med_thr, &args) != 0 ||
        spawn_rt_thread(&thr_low, IAQ_PRIO_LOCAL_DRAIN, pi_low_thr, &args) != 0) {
        fprintf(stderr, "ERROR: failed to spawn PI test threads\n");
        ctx.running = 0;
        pthread_cond_signal(&ctx.wake_cond);
        pthread_join(thr_act, NULL);
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }

    pthread_join(thr_low, NULL);
    pthread_join(thr_med, NULL);

    ctx.running = 0;
    pthread_mutex_lock(&ctx.wake_mutex);
    pthread_cond_signal(&ctx.wake_cond);
    pthread_mutex_unlock(&ctx.wake_mutex);
    pthread_join(thr_act, NULL);

    actuator_print_summary(&ctx,
                           (mode == RUN_MODE_BASELINE) ? "TC-01 PI BASELINE"
                                                       : "TC-02 PI RESOLUTION");

    if (csv_path && csv_path[0] != '\0') {
        if (actuator_write_csv(&ctx, csv_path) == 0) {
            printf("  CSV written    : %s\n", csv_path);
        } else {
            fprintf(stderr, "  WARNING: failed to write CSV to %s\n", csv_path);
        }
    }

    g_ctx = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
}

/* =========================================================================
 * FR-ACT-04 Probe: Check if QNX SDP 8.0 honors PTHREAD_PRIO_NONE
 * ========================================================================= */
static int run_pi_probe(void) {
    printf("=== [FR-ACT-04] QNX SDP 8.0 PTHREAD_PRIO_NONE Verification ===\n");
    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    int rc = pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE);
    printf("  pthread_mutexattr_setprotocol(PTHREAD_PRIO_NONE) -> rc=%d (%s)\n",
           rc, (rc == 0) ? "EOK" : strerror(rc));
    pthread_mutexattr_destroy(&attr);

    printf("\n[1/2] Testing 5 cycles with PTHREAD_PRIO_NONE mutex...\n");
    run_pi_test(RUN_MODE_BASELINE, SYNC_PROTO_NONE_MUTEX, 5, NULL);

    printf("\n[2/2] Testing 5 cycles with unnamed binary sem_t fallback...\n");
    run_pi_test(RUN_MODE_BASELINE, SYNC_PROTO_BINARY_SEM, 5, NULL);
    return 0;
}

/* =========================================================================
 * TC-06: Watchdog Stall & Fail-Safe ON Verification
 * ========================================================================= */
static void *sim_co2_stall_thr(void *arg) {
    sensor_node_ctx_t *ctx = (sensor_node_ctx_t *)arg;
    iaq_pin_to_core0();

    /* Normal 50 ms heartbeats for 300 ms (6 ticks) */
    struct timespec tick = {0, 50000000L};
    for (int i = 0; i < 6 && ctx->running; ++i) {
        atomic_fetch_add(&ctx->heartbeats[WD_THR_CO2], 1);
        nanosleep(&tick, NULL);
    }

    /* Inject 600 ms stall (FR-TEL-04 / TC-06) */
    ctx->wd_stall_start_ns = iaq_monotonic_ns();
    struct timespec stall = {0, 600000000L};
    nanosleep(&stall, NULL);
    return NULL;
}

static int run_watchdog_test(void) {
    sensor_node_ctx_t ctx;
    if (sensor_node_ctx_init(&ctx, RUN_MODE_RESOLUTION, SYNC_PROTO_PI_MUTEX) != 0) {
        return 1;
    }
    g_ctx = &ctx;

    atomic_store(&ctx.wd_monitor_mask[WD_THR_CO2], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_ACTUATOR], true);

    pthread_t thr_act, thr_wd, thr_co2;
    spawn_rt_thread(&thr_act, IAQ_PRIO_ACTUATOR, actuator_ctrl_thr, &ctx);
    spawn_rt_thread(&thr_wd,  IAQ_PRIO_WATCHDOG, watchdog_thr, &ctx);
    spawn_rt_thread(&thr_co2, IAQ_PRIO_CO2,      sim_co2_stall_thr, &ctx);

    pthread_join(thr_co2, NULL);

    /* Wait 150 ms more so watchdog finishes its check cycle */
    struct timespec tail = {0, 150000000L};
    nanosleep(&tail, NULL);

    ctx.running = 0;
    pthread_mutex_lock(&ctx.wake_mutex);
    pthread_cond_signal(&ctx.wake_cond);
    pthread_mutex_unlock(&ctx.wake_mutex);
    pthread_join(thr_act, NULL);
    pthread_join(thr_wd, NULL);

    printf("  actuator_ctrl_thr idle heartbeats: %llu (expected > 0, no false timeout)\n",
           (unsigned long long)atomic_load(&ctx.heartbeats[WD_THR_ACTUATOR]));
    watchdog_print_summary(&ctx);

    g_ctx = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
}

/* =========================================================================
 * TC-07 & FR-ACT-02: Autonomous Safety, Comfort Mode & 3-Sample Hysteresis
 * ========================================================================= */
static int run_autonomy_comfort_test(void) {
    sensor_node_ctx_t ctx;
    if (sensor_node_ctx_init(&ctx, RUN_MODE_RESOLUTION, SYNC_PROTO_PI_MUTEX) != 0) {
        return 1;
    }
    g_ctx = &ctx;

    pthread_t thr_act;
    spawn_rt_thread(&thr_act, IAQ_PRIO_ACTUATOR, actuator_ctrl_thr, &ctx);

    struct timespec settle = {0, 20000000L};
    nanosleep(&settle, NULL);

    const struct {
        const char *desc;
        float       co2;
        float       pm25;
        float       temp;
        float       hum;
    } steps[] = {
        {"Normal (all safe)",           500.0f, 10.0f, 24.0f, 50.0f},
        {"Comfort (Humidity > 70%)",    600.0f, 12.0f, 25.0f, 76.0f},
        {"Hard Breach (CO2 > 1000)",   1350.0f, 15.0f, 25.0f, 55.0f},
        {"Hysteresis hold (CO2=950)",   950.0f, 15.0f, 25.0f, 55.0f},
        {"Clear sample 1/3 (CO2=820)",  820.0f, 12.0f, 24.0f, 50.0f},
        {"Clear sample 2/3 (CO2=810)",  810.0f, 12.0f, 24.0f, 50.0f},
        {"Clear sample 3/3 (CO2=800)",  800.0f, 12.0f, 24.0f, 50.0f}
    };

    printf("\n=== [TC-07 / FR-ACT-02] Autonomy, Comfort & Hysteresis Verification ===\n");
    printf("  (No ipc_security_broker required — local safety path independent)\n");

    const uint32_t n = (uint32_t)(sizeof(steps) / sizeof(steps[0]));
    for (uint32_t i = 0; i < n; ++i) {
        iaq_sync_lock(&ctx.state_lock);
        ctx.latest_state.co2_ppm      = steps[i].co2;
        ctx.latest_state.pm25_ugm3    = steps[i].pm25;
        ctx.latest_state.temp_c       = steps[i].temp;
        ctx.latest_state.humidity_pct = steps[i].hum;
        iaq_sync_unlock(&ctx.state_lock);

        actuator_signal_anomaly(&ctx, i + 1, ClockCycles(), iaq_monotonic_ns());
        sem_wait(&ctx.sem_cycle_done);

        printf("  Step %u [%-28s] -> HVAC=%-13s ALARM=%s\n",
               i + 1,
               steps[i].desc,
               hvac_mode_str(ctx.hvac_mode),
               (ctx.alarm_state == ALARM_ON) ? "ON" : "OFF");
    }

    ctx.running = 0;
    pthread_mutex_lock(&ctx.wake_mutex);
    pthread_cond_signal(&ctx.wake_cond);
    pthread_mutex_unlock(&ctx.wake_mutex);
    pthread_join(thr_act, NULL);

    actuator_print_summary(&ctx, "TC-07 AUTONOMY");

    g_ctx = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
}

static void print_usage(const char *prog) {
    printf("Usage: %s [options]\n"
           "  --mode=baseline|resolution   Sync mode (default: resolution)\n"
           "  --test=pi|watchdog|autonomy|probe-pi   Test scenario (default: pi)\n"
           "  --cycles=<N>                 Number of PI cycles (default: 50 res / 10 base)\n"
           "  --csv=<filepath>             Export timing CSV (e.g. logs/tc02_pi_resolution.csv)\n"
           "  --force-sem                  Use binary sem_t fallback in baseline mode\n",
           prog);
}

int main(int argc, char **argv) {
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    run_mode_t mode        = RUN_MODE_RESOLUTION;
    const char *test_name  = "pi";
    const char *csv_path   = NULL;
    uint32_t    cycles     = 0;
    bool        force_sem  = false;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--mode=baseline") == 0) {
            mode = RUN_MODE_BASELINE;
        } else if (strcmp(argv[i], "--mode=resolution") == 0) {
            mode = RUN_MODE_RESOLUTION;
        } else if (strncmp(argv[i], "--test=", 7) == 0) {
            test_name = argv[i] + 7;
        } else if (strncmp(argv[i], "--cycles=", 9) == 0) {
            cycles = (uint32_t)atoi(argv[i] + 9);
        } else if (strncmp(argv[i], "--csv=", 6) == 0) {
            csv_path = argv[i] + 6;
        } else if (strcmp(argv[i], "--force-sem") == 0) {
            force_sem = true;
        } else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(argv[0]);
            return 0;
        }
    }

    iaq_pin_to_core0();

    if (strcmp(test_name, "probe-pi") == 0) {
        return run_pi_probe();
    }
    if (strcmp(test_name, "watchdog") == 0) {
        return run_watchdog_test();
    }
    if (strcmp(test_name, "autonomy") == 0) {
        return run_autonomy_comfort_test();
    }

    if (cycles == 0) {
        cycles = (mode == RUN_MODE_BASELINE) ? 10 : 50;
    }
    sync_proto_t proto = SYNC_PROTO_PI_MUTEX;
    if (mode == RUN_MODE_BASELINE) {
        proto = force_sem ? SYNC_PROTO_BINARY_SEM : SYNC_PROTO_NONE_MUTEX;
    }
    return run_pi_test(mode, proto, cycles, csv_path);
}
