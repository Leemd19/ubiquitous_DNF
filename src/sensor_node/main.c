/*
 * src/sensor_node/main.c
 * Process 1 (sensor_node) Unified Entry Point — Full 3-Member Integration
 *   - Gan (Member 1): 3 periodic sensor threads, moving-average filter, ring buffer
 *   - Tan (Member 2): hard real-time actuator_ctrl_thr (P=24, D<=10ms) & watchdog_thr (P=22)
 *   - Lee (Member 4): low-priority local_drain_thr (P=10, T=100ms) forwarding to broker
 *
 * Supports both continuous live multi-process daemon execution (--test=live, default)
 * and deterministic verification harnesses (--test=pi|race|watchdog|autonomy|probe-pi).
 */

#include "filter.h"
#include "iaq_protocol.h"
#include "mock_dataset.h"
#include "ring_buffer.h"
#include "sensor_node_ctx.h"
#include "sensors.h"

#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/neutrino.h>
#include <time.h>
#include <unistd.h>

static sensor_node_ctx_t *g_ctx     = NULL;
static iaq_ring_buffer_t *g_live_rb = NULL;

static void handle_signal(int sig) {
    (void)sig;
    if (g_ctx) {
        g_ctx->running = 0;
    }
    local_drain_wake_shutdown();
}

/*
 * Lock-free ring-buffer pop adapter for local_drain_thr:
 * local_drain_thr already holds ctx->state_lock (or intentionally bypasses it
 * when SYNC_PROTO_UNLOCKED in Scenario 2 baseline), so use_lock = 0 prevents
 * recursive mutex locking while preserving verbatim producer CRC-32.
 */
static int live_rb_pop_adapter(sensor_node_ctx_t *ctx, iaq_packet_t *out_pkt) {
    (void)ctx;
    if (g_live_rb == NULL || out_pkt == NULL) {
        return -1;
    }
    return (rb_pop_verbatim(g_live_rb, out_pkt, 0) != 0) ? 0 : -1;
}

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
 * Full Integrated Live / Race Mode (Gan Sensors + Tan Actuator/WD + Lee Drain)
 * ========================================================================= */
static int run_live_integrated_node(run_mode_t mode, bool race_test,
                                    uint32_t target_packets, uint32_t duration_sec,
                                    const char *csv_path) {
    sync_proto_t proto = SYNC_PROTO_PI_MUTEX;
    if (mode == RUN_MODE_BASELINE) {
        proto = race_test ? SYNC_PROTO_UNLOCKED : SYNC_PROTO_NONE_MUTEX;
    }

    sensor_node_ctx_t ctx;
    int rc = sensor_node_ctx_init(&ctx, mode, proto);
    if (rc != 0) {
        fprintf(stderr, "[sensor_node] ERROR: sensor_node_ctx_init failed (rc=%d: %s)\n",
                rc, strerror(rc));
        return 1;
    }
    g_ctx = &ctx;

    iaq_ring_buffer_t rb;
    rb_init(&rb, &ctx.state_lock);
    g_live_rb = &rb;
    local_drain_set_pop_fn(live_rb_pop_adapter);

    sensor_subsystem_t sub;
    sensors_init(&sub, &ctx, &rb, MOCK_PROFILE_CO2_SPIKE, 0U, 3.0f);
    if (race_test && mode == RUN_MODE_BASELINE) {
        sub.race_unlocked = 1;
        sub.inject_yield  = 1;
    }

    /* Enable watchdog liveness checks on all 4 monitored threads */
    atomic_store(&ctx.wd_monitor_mask[WD_THR_CO2], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_PM25], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_TEMP_HUM], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_ACTUATOR], true);

    printf("[SENSOR_NODE] Starting integrated Process 1 (mode=%s, race=%s, Core 0, SCHED_FIFO)\n",
           (mode == RUN_MODE_BASELINE) ? "BASELINE" : "QNX_RESOLUTION",
           race_test ? "ON" : "OFF");
    fflush(stdout);

    pthread_t thr_act, thr_wd, thr_drain;
    pthread_t sensor_tids[3];

    if (spawn_rt_thread(&thr_act, IAQ_PRIO_ACTUATOR, actuator_ctrl_thr, &ctx) != 0) {
        fprintf(stderr, "[sensor_node] ERROR: failed to spawn actuator_ctrl_thr\n");
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }
    if (spawn_rt_thread(&thr_wd, IAQ_PRIO_WATCHDOG, watchdog_thr, &ctx) != 0) {
        fprintf(stderr, "[sensor_node] ERROR: failed to spawn watchdog_thr\n");
        ctx.running = 0;
        pthread_cond_signal(&ctx.wake_cond);
        pthread_join(thr_act, NULL);
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }
    if (sensors_start(&sub, sensor_tids) != 0) {
        fprintf(stderr, "[sensor_node] ERROR: failed to spawn sensor threads\n");
        ctx.running = 0;
        pthread_cond_signal(&ctx.wake_cond);
        pthread_join(thr_act, NULL);
        pthread_join(thr_wd, NULL);
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }
    if (spawn_rt_thread(&thr_drain, IAQ_PRIO_LOCAL_DRAIN, local_drain_thr, &ctx) != 0) {
        fprintf(stderr, "[sensor_node] ERROR: failed to spawn local_drain_thr\n");
        ctx.running = 0;
        sensors_join(sensor_tids);
        pthread_cond_signal(&ctx.wake_cond);
        pthread_join(thr_act, NULL);
        pthread_join(thr_wd, NULL);
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }

    uint64_t start_ns = iaq_monotonic_ns();
    struct timespec poll_ts = {0, 100000000L}; /* 100 ms supervisor check */
    while (ctx.running) {
        nanosleep(&poll_ts, NULL);

        if (duration_sec > 0U) {
            uint64_t elapsed_s = (iaq_monotonic_ns() - start_ns) / 1000000000ULL;
            if (elapsed_s >= (uint64_t)duration_sec) {
                break;
            }
        }
        if (target_packets > 0U) {
            local_drain_stats_t ds;
            local_drain_get_stats(&ds);
            if (ds.drained_packets >= target_packets) {
                break;
            }
        }
    }

    /* Graceful NFR-03 teardown */
    ctx.running = 0;
    local_drain_wake_shutdown();
    sensors_join(sensor_tids);
    pthread_join(thr_drain, NULL);

    pthread_mutex_lock(&ctx.wake_mutex);
    pthread_cond_signal(&ctx.wake_cond);
    pthread_mutex_unlock(&ctx.wake_mutex);
    pthread_join(thr_act, NULL);
    pthread_join(thr_wd, NULL);

    actuator_print_summary(&ctx, race_test ? "SCENARIO 2 INTEGRATED" : "LIVE INTEGRATED RUN");
    watchdog_print_summary(&ctx);
    local_drain_print_summary();

    if (csv_path && csv_path[0] != '\0') {
        if (actuator_write_csv(&ctx, csv_path) == 0) {
            printf("  CSV written    : %s\n", csv_path);
        }
    }

    local_drain_set_pop_fn(NULL);
    g_live_rb = NULL;
    g_ctx     = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
}

/* =========================================================================
 * Scenario 1 (TC-01 / TC-02): Deterministic Priority Inversion Harness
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
        iaq_sync_lock(&ctx->state_lock);
        sem_post(&ctx->sem_med_start);
        busy_spin_ms(args->low_hold_ms);
        iaq_sync_unlock(&ctx->state_lock);

        sem_wait(&ctx->sem_cycle_done);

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
        sem_wait(&ctx->sem_med_start);
        if (!ctx->running) {
            break;
        }
        uint64_t t0_cycles = ClockCycles();
        uint64_t t0_ns     = iaq_monotonic_ns();
        actuator_signal_anomaly(ctx, c, t0_cycles, t0_ns);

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
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }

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
        }
    }

    g_ctx = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
}

static int run_pi_probe(void) {
    printf("=== [FR-ACT-04] QNX SDP 8.0 PTHREAD_PRIO_NONE Verification ===\n");
    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    int rc = pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE);
    printf("  pthread_mutexattr_setprotocol(PTHREAD_PRIO_NONE) -> rc=%d (%s)\n",
           rc, (rc == 0) ? "EOK" : strerror(rc));
    pthread_mutexattr_destroy(&attr);

    run_pi_test(RUN_MODE_BASELINE, SYNC_PROTO_NONE_MUTEX, 5, NULL);
    run_pi_test(RUN_MODE_BASELINE, SYNC_PROTO_BINARY_SEM, 5, NULL);
    return 0;
}

/* =========================================================================
 * TC-06: Watchdog Stall & Fail-Safe ON Verification
 * ========================================================================= */
static void *sim_co2_stall_thr(void *arg) {
    sensor_node_ctx_t *ctx = (sensor_node_ctx_t *)arg;
    iaq_pin_to_core0();

    struct timespec tick = {0, 50000000L};
    for (int i = 0; i < 6 && ctx->running; ++i) {
        atomic_fetch_add(&ctx->heartbeats[WD_THR_CO2], 1);
        nanosleep(&tick, NULL);
    }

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
               i + 1, steps[i].desc,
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
           "  --mode=baseline|resolution         Sync mode (default: resolution)\n"
           "  --test=live|pi|race|watchdog|autonomy|probe-pi (default: live)\n"
           "  --cycles=<N>                       Number of PI cycles\n"
           "  --count=<N>                        Target packet count for --test=race\n"
           "  --duration=<sec>                   Auto-stop live daemon after N seconds\n"
           "  --csv=<filepath>                   Export actuator timing CSV\n"
           "  --force-sem                        Use binary sem_t fallback in PI baseline\n",
           prog);
}

int main(int argc, char **argv) {
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    run_mode_t  mode         = RUN_MODE_RESOLUTION;
    const char *test_name    = "live";
    const char *csv_path     = NULL;
    uint32_t    cycles       = 0;
    uint32_t    count        = 0;
    uint32_t    duration_sec = 0;
    bool        force_sem    = false;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--mode=baseline") == 0) {
            mode = RUN_MODE_BASELINE;
        } else if (strcmp(argv[i], "--mode=resolution") == 0) {
            mode = RUN_MODE_RESOLUTION;
        } else if (strncmp(argv[i], "--test=", 7) == 0) {
            test_name = argv[i] + 7;
        } else if (strncmp(argv[i], "--cycles=", 9) == 0) {
            cycles = (uint32_t)atoi(argv[i] + 9);
        } else if (strncmp(argv[i], "--count=", 8) == 0) {
            count = (uint32_t)atoi(argv[i] + 8);
        } else if (strncmp(argv[i], "--duration=", 11) == 0) {
            duration_sec = (uint32_t)atoi(argv[i] + 11);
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

    if (strcmp(test_name, "live") == 0) {
        return run_live_integrated_node(mode, false, count, duration_sec, csv_path);
    }
    if (strcmp(test_name, "race") == 0) {
        return run_live_integrated_node(mode, true, count ? count : 200U, duration_sec, csv_path);
    }
    if (strcmp(test_name, "probe-pi") == 0) {
        return run_pi_probe();
    }
    if (strcmp(test_name, "watchdog") == 0) {
        return run_watchdog_test();
    }
    if (strcmp(test_name, "autonomy") == 0) {
        return run_autonomy_comfort_test();
    }
    if (strcmp(test_name, "pi") == 0) {
        if (cycles == 0) {
            cycles = (mode == RUN_MODE_BASELINE) ? 10U : 50U;
        }
        sync_proto_t proto = SYNC_PROTO_PI_MUTEX;
        if (mode == RUN_MODE_BASELINE) {
            proto = force_sem ? SYNC_PROTO_BINARY_SEM : SYNC_PROTO_NONE_MUTEX;
        }
        return run_pi_test(mode, proto, cycles, csv_path);
    }

    print_usage(argv[0]);
    return 1;
}
