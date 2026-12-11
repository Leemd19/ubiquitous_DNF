#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>
#include <time.h>

#include "filter.h"
#include "iaq_protocol.h"
#include "mock_dataset.h"
#include "ring_buffer.h"
#include "sensor_node_ctx.h"
#include "sensors.h"

typedef enum {
    TEST_MODE_NONE = 0,
    TEST_MODE_PI   = 1,
    TEST_MODE_RACE = 2
} test_mode_t;

typedef struct {
    int         is_baseline;
    test_mode_t test_mode;
    uint32_t    cycles;
    uint32_t    count;
    int         run_sensors;
} cli_config_t;

static volatile sig_atomic_t g_shutdown_req = 0;

/*
 * Weak local fallbacks for QNX helpers & iaq_sync_* (canonical implementations
 * live in Tan's actuator.c branch). Marked weak so integration links cleanly.
 */
__attribute__((weak))
int iaq_pin_to_core0(void)
{
    unsigned runmask = 1U;
    return (ThreadCtl(_NTO_TCTL_RUNMASK, (void *)(uintptr_t)runmask) == -1) ? -1 : 0;
}

__attribute__((weak))
uint64_t iaq_monotonic_ns(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0ULL;
    }
    return ((uint64_t)ts.tv_sec * 1000000000ULL) + (uint64_t)ts.tv_nsec;
}

__attribute__((weak))
void actuator_signal_anomaly(sensor_node_ctx_t *ctx, uint32_t cycle_id,
                             uint64_t t0_cycles, uint64_t t0_ns)
{
    if (ctx == NULL) {
        return;
    }
    (void)pthread_mutex_lock(&ctx->wake_mutex);
    ctx->anomaly_pending   = true;
    ctx->pending_cycle_id  = cycle_id;
    ctx->pending_t0_cycles = t0_cycles;
    ctx->pending_t0_ns     = t0_ns;
    (void)pthread_cond_signal(&ctx->wake_cond);
    (void)pthread_mutex_unlock(&ctx->wake_mutex);
}
__attribute__((weak))
int iaq_sync_init(iaq_sync_lock_t *lock, sync_proto_t proto)
{
    int rc;

    if (lock == NULL) {
        return EINVAL;
    }

    memset(lock, 0, sizeof(*lock));
    lock->proto = proto;

    if (proto == SYNC_PROTO_UNLOCKED) {
        lock->initialized = true;
        return 0;
    }

    if (proto == SYNC_PROTO_BINARY_SEM) {
        if (sem_init(&lock->sem, 0, 1U) != 0) {
            return errno;
        }
        lock->initialized = true;
        return 0;
    }

    pthread_mutexattr_t attr;
    rc = pthread_mutexattr_init(&attr);
    if (rc != 0) {
        return rc;
    }

    int p = (proto == SYNC_PROTO_PI_MUTEX) ? PTHREAD_PRIO_INHERIT : PTHREAD_PRIO_NONE;
    rc = pthread_mutexattr_setprotocol(&attr, p);
    if (rc != 0 && proto == SYNC_PROTO_NONE_MUTEX) {
        (void)pthread_mutexattr_destroy(&attr);
        lock->proto = SYNC_PROTO_BINARY_SEM;
        if (sem_init(&lock->sem, 0, 1U) != 0) {
            return errno;
        }
        lock->initialized = true;
        return 0;
    }
    if (rc != 0) {
        (void)pthread_mutexattr_destroy(&attr);
        return rc;
    }

    rc = pthread_mutex_init(&lock->mutex, &attr);
    (void)pthread_mutexattr_destroy(&attr);
    if (rc != 0) {
        return rc;
    }

    lock->initialized = true;
    return 0;
}

__attribute__((weak))
void iaq_sync_destroy(iaq_sync_lock_t *lock)
{
    if (lock == NULL || !lock->initialized) {
        return;
    }

    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        (void)sem_destroy(&lock->sem);
    } else if (lock->proto == SYNC_PROTO_PI_MUTEX || lock->proto == SYNC_PROTO_NONE_MUTEX) {
        (void)pthread_mutex_destroy(&lock->mutex);
    }

    lock->initialized = false;
}

__attribute__((weak))
int iaq_sync_lock(iaq_sync_lock_t *lock)
{
    if (lock == NULL || !lock->initialized) {
        return EINVAL;
    }
    if (lock->proto == SYNC_PROTO_UNLOCKED) {
        return 0;
    }
    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        while (sem_wait(&lock->sem) != 0) {
            if (errno != EINTR) {
                return errno;
            }
        }
        return 0;
    }
    return pthread_mutex_lock(&lock->mutex);
}

__attribute__((weak))
int iaq_sync_unlock(iaq_sync_lock_t *lock)
{
    if (lock == NULL || !lock->initialized) {
        return EINVAL;
    }
    if (lock->proto == SYNC_PROTO_UNLOCKED) {
        return 0;
    }
    if (lock->proto == SYNC_PROTO_BINARY_SEM) {
        return (sem_post(&lock->sem) == 0) ? 0 : errno;
    }
    return pthread_mutex_unlock(&lock->mutex);
}

static void handle_shutdown_signal(int signo)
{
    (void)signo;
    g_shutdown_req = 1;
}

static int install_signal_handlers(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    if (sigaction(SIGINT, &sa, NULL) != 0) {
        return errno;
    }
    if (sigaction(SIGTERM, &sa, NULL) != 0) {
        return errno;
    }
    return 0;
}

static int parse_u32_positive(const char *str, uint32_t *out)
{
    char *end = NULL;
    unsigned long val;

    if (str == NULL || *str == '\0') {
        return -1;
    }

    errno = 0;
    val = strtoul(str, &end, 10);
    if (errno != 0 || end == str || *end != '\0' || val == 0UL || val > UINT32_MAX) {
        return -1;
    }

    *out = (uint32_t)val;
    return 0;
}

static void print_usage(const char *prog)
{
    printf("Usage: %s [--mode=baseline|resolution] [--test=none|pi|race] "
           "[--cycles=N] [--count=N] [--run-sensors]\n",
           prog);
}

static int parse_cli(int argc, char *argv[], cli_config_t *cfg)
{
    cfg->is_baseline = 0;
    cfg->test_mode   = TEST_MODE_NONE;
    cfg->cycles      = 50U;
    cfg->count       = 200U;
    cfg->run_sensors = 1;

    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];

        if (strcmp(arg, "--help") == 0 || strcmp(arg, "-h") == 0) {
            print_usage(argv[0]);
            return 1;
        } else if (strcmp(arg, "--run-sensors") == 0) {
            cfg->run_sensors = 1;
        } else if (strncmp(arg, "--mode=", 7) == 0) {
            const char *val = arg + 7;
            if (strcmp(val, "baseline") == 0) {
                cfg->is_baseline = 1;
            } else if (strcmp(val, "resolution") == 0) {
                cfg->is_baseline = 0;
            } else {
                fprintf(stderr, "Error: invalid --mode value '%s'\n", val);
                return -1;
            }
        } else if (strncmp(arg, "--test=", 7) == 0) {
            const char *val = arg + 7;
            if (strcmp(val, "none") == 0) {
                cfg->test_mode = TEST_MODE_NONE;
            } else if (strcmp(val, "pi") == 0) {
                cfg->test_mode = TEST_MODE_PI;
            } else if (strcmp(val, "race") == 0) {
                cfg->test_mode = TEST_MODE_RACE;
            } else {
                fprintf(stderr, "Error: invalid --test value '%s'\n", val);
                return -1;
            }
        } else if (strncmp(arg, "--cycles=", 9) == 0) {
            if (parse_u32_positive(arg + 9, &cfg->cycles) != 0) {
                fprintf(stderr, "Error: invalid --cycles value '%s'\n", arg + 9);
                return -1;
            }
        } else if (strncmp(arg, "--count=", 8) == 0) {
            if (parse_u32_positive(arg + 8, &cfg->count) != 0) {
                fprintf(stderr, "Error: invalid --count value '%s'\n", arg + 8);
                return -1;
            }
        } else {
            fprintf(stderr, "Error: unknown argument '%s'\n", arg);
            return -1;
        }
    }

    return 0;
}

static const char *test_mode_str(test_mode_t mode)
{
    switch (mode) {
    case TEST_MODE_PI:
        return "pi";
    case TEST_MODE_RACE:
        return "race";
    case TEST_MODE_NONE:
    default:
        return "none";
    }
}

static float abs_f32(float x)
{
    return (x < 0.0f) ? -x : x;
}

static int run_phase0_self_check(const cli_config_t *cfg)
{
    static const char crc_vec[] = "123456789";
    static const uint32_t expected_crc = 0xCBF43926U;
    uint32_t actual_crc = iaq_crc32_compute(crc_vec, sizeof(crc_vec) - 1U);
    int all_ok = 1;

    printf("=== sensor_node Phase 0 Startup Self-Check ===\n");
    printf("Config: mode=%s test=%s cycles=%" PRIu32 " count=%" PRIu32 "\n",
           cfg->is_baseline ? "baseline" : "resolution",
           test_mode_str(cfg->test_mode),
           cfg->cycles,
           cfg->count);

    /* (a) Protocol struct layout check */
    printf("[CHECK A] sizeof(iaq_packet_t) = %zu (expected 48), "
           "offsetof(iaq_packet_t, crc32) = %zu (expected 44) -> %s\n",
           sizeof(iaq_packet_t),
           offsetof(iaq_packet_t, crc32),
           (sizeof(iaq_packet_t) == 48U && offsetof(iaq_packet_t, crc32) == 44U) ? "PASS" : "FAIL");
    if (sizeof(iaq_packet_t) != 48U || offsetof(iaq_packet_t, crc32) != 44U) {
        all_ok = 0;
    }

    /* (b) IEEE 802.3 CRC-32 check vector */
    printf("[CHECK B] iaq_crc32_compute(\"123456789\", 9) = 0x%08" PRIX32
           " (expected 0x%08" PRIX32 ") -> %s\n",
           actual_crc,
           expected_crc,
           (actual_crc == expected_crc) ? "PASS" : "FAIL");
    if (actual_crc != expected_crc) {
        all_ok = 0;
    }

    /* (c) QNX SDP 8.0 PTHREAD_PRIO_NONE probe (FR-ACT-04) */
    pthread_mutexattr_t attr;
    int rc_init = pthread_mutexattr_init(&attr);
    if (rc_init != 0) {
        printf("[CHECK C] pthread_mutexattr_init failed: rc=%d (%s) -> FAIL\n",
               rc_init, strerror(rc_init));
        all_ok = 0;
    } else {
        int rc_none = pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE);
        int readback = -1;
        int rc_get = pthread_mutexattr_getprotocol(&attr, &readback);
        if (rc_none == 0) {
            printf("[CHECK C] pthread_mutexattr_setprotocol(PTHREAD_PRIO_NONE) = EOK (0)"
                   " [getprotocol rc=%d, proto=%d (%s)]\n",
                   rc_get,
                   readback,
                   (readback == PTHREAD_PRIO_NONE) ? "PTHREAD_PRIO_NONE" : "OTHER");
        } else {
            printf("[CHECK C] pthread_mutexattr_setprotocol(PTHREAD_PRIO_NONE) = %d (%s)"
                   " -> binary sem_t fallback required\n",
                   rc_none, strerror(rc_none));
        }
        (void)pthread_mutexattr_destroy(&attr);
    }

    return all_ok ? 0 : -1;
}

static int run_phase1_self_check(void)
{
    int all_ok = 1;
    iaq_ma_filter_t f;

    printf("=== sensor_node Phase 1 Filter & Mock Dataset Self-Check ===\n");

    /* 1. Moving-average exactness on a known 5-sample window */
    iaq_filter_init(&f, IAQ_FILTER_DEFAULT_WINDOW);
    static const float known_vals[6] = { 100.0f, 200.0f, 300.0f, 400.0f, 500.0f, 600.0f };
    float ma5 = 0.0f;
    float ma6 = 0.0f;
    for (uint32_t i = 0U; i < 5U; i++) {
        ma5 = iaq_filter_update(&f, known_vals[i]);
    }
    ma6 = iaq_filter_update(&f, known_vals[5]);
    int ma_ok = (abs_f32(ma5 - 300.0f) < 1e-4f) && (abs_f32(ma6 - 400.0f) < 1e-4f);
    printf("[PHASE1 A] 5-sample MA exactness: ma5=%.2f (exp 300.00), ma6=%.2f (exp 400.00) -> %s\n",
           (double)ma5, (double)ma6, ma_ok ? "PASS" : "FAIL");
    if (!ma_ok) {
        all_ok = 0;
    }

    /* 2. Step-response filter lag on MOCK_PROFILE_CO2_SPIKE (simulated T=50ms) */
    iaq_filter_reset(&f);
    iaq_lag_tracker_t co2_lag;
    iaq_lag_tracker_init(&co2_lag, IAQ_CO2_ALERT_PPM);
    uint32_t co2_clear_streak = 0U;
    uint32_t co2_max_clear_streak = 0U;
    for (uint32_t i = 0U; i < (uint32_t)MOCK_DATASET_CO2_SPIKE_LEN; i++) {
        iaq_mock_sample_t s = iaq_mock_get_sample(MOCK_PROFILE_CO2_SPIKE, i, 0U);
        float filt = iaq_filter_update(&f, s.co2_ppm);
        uint64_t sim_ts_ns = (uint64_t)i * 50000000ULL;
        (void)iaq_lag_tracker_observe(&co2_lag, i, sim_ts_ns, s.co2_ppm, filt);

        if (co2_lag.filtered_crossed) {
            if (filt < IAQ_CO2_CLEAR_PPM) {
                co2_clear_streak++;
                if (co2_clear_streak > co2_max_clear_streak) {
                    co2_max_clear_streak = co2_clear_streak;
                }
            } else {
                co2_clear_streak = 0U;
            }
        }
    }
    int co2_ok = co2_lag.raw_crossed && co2_lag.filtered_crossed &&
                 (co2_lag.raw_cross_sample < co2_lag.filtered_cross_sample) &&
                 (co2_max_clear_streak >= 5U);
    printf("[PHASE1 B] CO2 spike lag: raw_idx=%" PRIu32 ", filt_idx=%" PRIu32
           ", filter_lag_samples=%" PRIu32 ", filter_lag_ms=%.1f (T=50ms), clear_streak=%" PRIu32
           " -> %s\n",
           co2_lag.raw_cross_sample,
           co2_lag.filtered_cross_sample,
           co2_lag.filter_lag_samples,
           co2_lag.filter_lag_ms,
           co2_max_clear_streak,
           co2_ok ? "PASS" : "FAIL");
    if (!co2_ok) {
        all_ok = 0;
    }

    /* 3. PM2.5 spike threshold & recovery check */
    iaq_filter_reset(&f);
    iaq_lag_tracker_t pm25_lag;
    iaq_lag_tracker_init(&pm25_lag, IAQ_PM25_ALERT_UGM3);
    uint32_t pm25_clear_streak = 0U;
    uint32_t pm25_max_clear_streak = 0U;
    for (uint32_t i = 0U; i < (uint32_t)MOCK_DATASET_PM25_SPIKE_LEN; i++) {
        iaq_mock_sample_t s = iaq_mock_get_sample(MOCK_PROFILE_PM25_SPIKE, i, 0U);
        float filt = iaq_filter_update(&f, s.pm25_ugm3);
        uint64_t sim_ts_ns = (uint64_t)i * 50000000ULL;
        (void)iaq_lag_tracker_observe(&pm25_lag, i, sim_ts_ns, s.pm25_ugm3, filt);

        if (pm25_lag.filtered_crossed) {
            if (filt < IAQ_PM25_CLEAR_UGM3) {
                pm25_clear_streak++;
                if (pm25_clear_streak > pm25_max_clear_streak) {
                    pm25_max_clear_streak = pm25_clear_streak;
                }
            } else {
                pm25_clear_streak = 0U;
            }
        }
    }
    int pm25_ok = pm25_lag.raw_crossed && pm25_lag.filtered_crossed &&
                  (pm25_lag.raw_cross_sample < pm25_lag.filtered_cross_sample) &&
                  (pm25_max_clear_streak >= 5U);
    printf("[PHASE1 C] PM2.5 spike lag: raw_idx=%" PRIu32 ", filt_idx=%" PRIu32
           ", filter_lag_samples=%" PRIu32 ", filter_lag_ms=%.1f, clear_streak=%" PRIu32
           " -> %s\n",
           pm25_lag.raw_cross_sample,
           pm25_lag.filtered_cross_sample,
           pm25_lag.filter_lag_samples,
           pm25_lag.filter_lag_ms,
           pm25_max_clear_streak,
           pm25_ok ? "PASS" : "FAIL");
    if (!pm25_ok) {
        all_ok = 0;
    }

    /* 4. Comfort profile check (CO2/PM2.5 safe, Temp > 30 C and RH > 70%) */
    iaq_ma_filter_t f_co2, f_pm25, f_temp, f_hum;
    iaq_filter_init(&f_co2, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&f_pm25, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&f_temp, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&f_hum, IAQ_FILTER_DEFAULT_WINDOW);
    float c_co2 = 0.0f, c_pm25 = 0.0f, c_temp = 0.0f, c_hum = 0.0f;
    for (uint32_t i = 0U; i < (uint32_t)MOCK_DATASET_COMFORT_LEN; i++) {
        iaq_mock_sample_t s = iaq_mock_get_sample(MOCK_PROFILE_COMFORT, i, 0U);
        c_co2  = iaq_filter_update(&f_co2, s.co2_ppm);
        c_pm25 = iaq_filter_update(&f_pm25, s.pm25_ugm3);
        c_temp = iaq_filter_update(&f_temp, s.temp_c);
        c_hum  = iaq_filter_update(&f_hum, s.humidity_pct);
    }
    int comfort_ok = (c_co2 <= IAQ_CO2_ALERT_PPM) && (c_pm25 <= IAQ_PM25_ALERT_UGM3) &&
                     (c_temp > IAQ_TEMP_COMFORT_C) && (c_hum > IAQ_HUMIDITY_COMFORT_PCT);
    printf("[PHASE1 D] Comfort profile: co2=%.1f, pm25=%.1f, temp=%.1fC, hum=%.1f%% -> %s\n",
           (double)c_co2, (double)c_pm25, (double)c_temp, (double)c_hum,
           comfort_ok ? "PASS" : "FAIL");
    if (!comfort_ok) {
        all_ok = 0;
    }

    return all_ok ? 0 : -1;
}

typedef struct {
    iaq_ring_buffer_t *rb;
    uint32_t           target_count;
    int                use_lock;
    int                inject_yield;
    atomic_bool        producer_done;
    uint32_t           popped_count;
    uint32_t           crc_fail_count;
} race_preview_ctx_t;

static void *race_producer_thr(void *arg)
{
    race_preview_ctx_t *rc = (race_preview_ctx_t *)arg;

    for (uint32_t seq = 1U; seq <= rc->target_count; seq++) {
        iaq_packet_t pkt;
        memset(&pkt, 0, sizeof(pkt));
        pkt.timestamp_ns   = (uint64_t)seq * 1000000ULL;
        pkt.trigger_cycles = (uint64_t)seq * 1000ULL;
        pkt.seq_num        = seq;
        pkt.co2_ppm        = 550.0f + (float)(seq % 900U);
        pkt.pm25_ugm3      = 12.0f + (float)(seq % 40U);
        pkt.temp_c         = 24.5f;
        pkt.humidity_pct   = 52.0f;
        pkt.auth_token     = IAQ_AUTH_TOKEN;
        pkt.msg_type       = (uint16_t)MSG_IAQ_SUBMIT;
        pkt.flags          = rc->use_lock ? 0U : (uint16_t)IAQ_FLAG_BASELINE;

        rb_push_with_crc(rc->rb, &pkt, rc->use_lock, rc->inject_yield);
        if (rc->use_lock != 0) {
            (void)sched_yield();
        }
    }

    atomic_store(&rc->producer_done, true);
    return NULL;
}

static void *race_consumer_thr(void *arg)
{
    race_preview_ctx_t *rc = (race_preview_ctx_t *)arg;
    uint32_t drain_budget = rc->target_count + IAQ_RING_BUFFER_CAPACITY + 16U;

    while (rc->popped_count < drain_budget) {
        iaq_packet_t out;
        memset(&out, 0, sizeof(out));
        if (rb_pop_verbatim(rc->rb, &out, rc->use_lock) != 0) {
            rc->popped_count++;
            if (out.crc32 != iaq_packet_crc32(&out)) {
                rc->crc_fail_count++;
            }
        } else {
            if (atomic_load(&rc->producer_done)) {
                break;
            }
            (void)sched_yield();
        }
    }

    return NULL;
}

static int run_race_preview_case(uint32_t count, int use_lock, int inject_yield,
                                 uint32_t *out_popped, uint32_t *out_crc_fails)
{
    iaq_sync_lock_t lock;
    iaq_ring_buffer_t rb;
    race_preview_ctx_t rctx;
    pthread_t prod_tid;
    pthread_t cons_tid;

    int rc = iaq_sync_init(&lock, use_lock ? SYNC_PROTO_PI_MUTEX : SYNC_PROTO_UNLOCKED);
    if (rc != 0) {
        return rc;
    }

    rb_init(&rb, &lock);
    memset(&rctx, 0, sizeof(rctx));
    rctx.rb = &rb;
    rctx.target_count = count;
    rctx.use_lock = use_lock;
    rctx.inject_yield = inject_yield;
    atomic_init(&rctx.producer_done, false);

    rc = pthread_create(&cons_tid, NULL, race_consumer_thr, &rctx);
    if (rc != 0) {
        iaq_sync_destroy(&lock);
        return rc;
    }
    rc = pthread_create(&prod_tid, NULL, race_producer_thr, &rctx);
    if (rc != 0) {
        atomic_store(&rctx.producer_done, true);
        (void)pthread_join(cons_tid, NULL);
        iaq_sync_destroy(&lock);
        return rc;
    }

    (void)pthread_join(prod_tid, NULL);
    (void)pthread_join(cons_tid, NULL);

    *out_popped = rctx.popped_count;
    *out_crc_fails = rctx.crc_fail_count;

    iaq_sync_destroy(&lock);
    return 0;
}

static int run_phase2_self_check(uint32_t race_count)
{
    int all_ok = 1;
    iaq_sync_lock_t lock;
    iaq_ring_buffer_t rb;

    printf("=== sensor_node Phase 2 Ring Buffer & CRC-32 Self-Check ===\n");

    if (iaq_sync_init(&lock, SYNC_PROTO_PI_MUTEX) != 0) {
        fprintf(stderr, "[PHASE2] iaq_sync_init failed\n");
        return -1;
    }

    /* [PHASE2 A] Producer CRC + verbatim pop */
    rb_init(&rb, &lock);
    iaq_packet_t in_pkt;
    iaq_packet_t out_pkt;
    memset(&in_pkt, 0, sizeof(in_pkt));
    memset(&out_pkt, 0, sizeof(out_pkt));
    in_pkt.timestamp_ns   = 123456789ULL;
    in_pkt.trigger_cycles = 987654321ULL;
    in_pkt.seq_num        = 1U;
    in_pkt.co2_ppm        = 1125.5f;
    in_pkt.pm25_ugm3      = 18.25f;
    in_pkt.temp_c         = 25.0f;
    in_pkt.humidity_pct   = 55.0f;
    in_pkt.auth_token     = IAQ_AUTH_TOKEN;
    in_pkt.msg_type       = (uint16_t)MSG_IAQ_SUBMIT;
    in_pkt.flags          = (uint16_t)IAQ_FLAG_CO2_ALERT;

    rb_push_with_crc(&rb, &in_pkt, 1, 0);
    int popped = rb_pop_verbatim(&rb, &out_pkt, 1);
    int p2a_ok = (popped == 1) &&
                 (out_pkt.seq_num == 1U) &&
                 (out_pkt.crc32 == iaq_packet_crc32(&out_pkt)) &&
                 (out_pkt.crc32 == in_pkt.crc32);
    printf("[PHASE2 A] Producer CRC + verbatim pop: popped=%d, seq=%" PRIu32
           ", crc=0x%08" PRIX32 " -> %s\n",
           popped, out_pkt.seq_num, out_pkt.crc32, p2a_ok ? "PASS" : "FAIL");
    if (!p2a_ok) {
        all_ok = 0;
    }

    /* [PHASE2 B] Overwrite-oldest overflow (IAQ_RING_BUFFER_CAPACITY + 5 pushes) */
    rb_init(&rb, &lock);
    uint32_t total_pushes = IAQ_RING_BUFFER_CAPACITY + 5U;
    for (uint32_t seq = 1U; seq <= total_pushes; seq++) {
        iaq_packet_t p;
        memset(&p, 0, sizeof(p));
        p.seq_num      = seq;
        p.co2_ppm      = 500.0f + (float)seq;
        p.auth_token   = IAQ_AUTH_TOKEN;
        p.msg_type     = (uint16_t)MSG_IAQ_SUBMIT;
        rb_push_with_crc(&rb, &p, 1, 0);
    }
    uint32_t ovf = rb.rb_overflow_count;
    uint32_t cnt = rb.count;
    iaq_packet_t first_out;
    memset(&first_out, 0, sizeof(first_out));
    int first_popped = rb_pop_verbatim(&rb, &first_out, 1);
    int p2b_ok = (ovf == 5U) &&
                 (cnt == IAQ_RING_BUFFER_CAPACITY) &&
                 (first_popped == 1) &&
                 (first_out.seq_num == 6U) &&
                 (first_out.crc32 == iaq_packet_crc32(&first_out));
    printf("[PHASE2 B] Overwrite-oldest overflow: pushes=%" PRIu32 ", ovf=%" PRIu32
           " (exp 5), count=%" PRIu32 " (exp %u), first_seq=%" PRIu32 " (exp 6) -> %s\n",
           total_pushes, ovf, cnt, (unsigned)IAQ_RING_BUFFER_CAPACITY,
           first_out.seq_num, p2b_ok ? "PASS" : "FAIL");
    if (!p2b_ok) {
        all_ok = 0;
    }

    iaq_sync_destroy(&lock);

    /* [PHASE2 C] 2-thread concurrent race preview (Baseline unlocked vs. Resolution locked) */
    uint32_t base_popped = 0U, base_fails = 0U;
    uint32_t res_popped = 0U, res_fails = 0U;
    int rc_base = run_race_preview_case(race_count, 0, 1, &base_popped, &base_fails);
    int rc_res  = run_race_preview_case(race_count, 1, 0, &res_popped, &res_fails);
    int p2c_ok = (rc_base == 0) && (rc_res == 0) &&
                 (base_fails > 0U) &&
                 (res_popped > 0U) && (res_fails == 0U);
    printf("[PHASE2 C] 2-thread race preview (%" PRIu32 " pkts): "
           "baseline[popped=%" PRIu32 ", crc_fail=%" PRIu32 " (>0)], "
           "resolution[popped=%" PRIu32 ", crc_fail=%" PRIu32 " (==0)] -> %s\n",
           race_count, base_popped, base_fails, res_popped, res_fails,
           p2c_ok ? "PASS" : "FAIL");
    if (!p2c_ok) {
        all_ok = 0;
    }

    return all_ok ? 0 : -1;
}

static int run_phase3_live_sensors(const cli_config_t *cfg)
{
    sensor_node_ctx_t ctx;
    iaq_ring_buffer_t rb;
    sensor_subsystem_t sub;
    pthread_t sensor_tids[3];

    printf("=== sensor_node Phase 3 Live Periodic Sensor Threads (1.5s CO2 Spike) ===\n");

    memset(&ctx, 0, sizeof(ctx));
    ctx.running   = 1;
    ctx.run_mode  = cfg->is_baseline ? RUN_MODE_BASELINE : RUN_MODE_RESOLUTION;
    ctx.pin_core0 = true;

    sync_proto_t proto = cfg->is_baseline ? SYNC_PROTO_NONE_MUTEX : SYNC_PROTO_PI_MUTEX;
    if (iaq_sync_init(&ctx.state_lock, proto) != 0) {
        fprintf(stderr, "[PHASE3] iaq_sync_init failed\n");
        return -1;
    }

    if (pthread_mutex_init(&ctx.wake_mutex, NULL) != 0) {
        iaq_sync_destroy(&ctx.state_lock);
        return -1;
    }

    pthread_condattr_t cattr;
    if (pthread_condattr_init(&cattr) != 0 ||
        pthread_condattr_setclock(&cattr, CLOCK_MONOTONIC) != 0 ||
        pthread_cond_init(&ctx.wake_cond, &cattr) != 0) {
        (void)pthread_condattr_destroy(&cattr);
        (void)pthread_mutex_destroy(&ctx.wake_mutex);
        iaq_sync_destroy(&ctx.state_lock);
        return -1;
    }
    (void)pthread_condattr_destroy(&cattr);

    if (sem_init(&ctx.sem_med_start, 0, 0U) != 0) {
        (void)pthread_cond_destroy(&ctx.wake_cond);
        (void)pthread_mutex_destroy(&ctx.wake_mutex);
        iaq_sync_destroy(&ctx.state_lock);
        return -1;
    }

    for (int i = 0; i < WD_THR_COUNT; i++) {
        atomic_init(&ctx.heartbeats[i], 0U);
    }

    rb_init(&rb, &ctx.state_lock);
    sensors_init(&sub, &ctx, &rb, MOCK_PROFILE_CO2_SPIKE, cfg->cycles, 0.0f);
    sub.pi_fault_armed = (cfg->test_mode == TEST_MODE_PI) ? 1 : 0;
    sub.race_unlocked  = (cfg->is_baseline && cfg->test_mode == TEST_MODE_RACE) ? 1 : 0;
    sub.inject_yield   = sub.race_unlocked;

    int rc = sensors_start(&sub, sensor_tids);
    if (rc != 0) {
        fprintf(stderr, "[PHASE3] sensors_start failed: %d (%s)\n", rc, strerror(rc));
        (void)sem_destroy(&ctx.sem_med_start);
        (void)pthread_cond_destroy(&ctx.wake_cond);
        (void)pthread_mutex_destroy(&ctx.wake_mutex);
        iaq_sync_destroy(&ctx.state_lock);
        return -1;
    }

    /* Drive a 1.5-second drain loop using a QNX CLOCK_MONOTONIC pulse timer (25 ms tick) */
    int drain_chid = ChannelCreate(0);
    int drain_coid = (drain_chid != -1)
                         ? ConnectAttach(0, 0, drain_chid, _NTO_SIDE_CHANNEL, 0)
                         : -1;
    timer_t drain_timer;
    int timer_ok = 0;
    if (drain_coid != -1) {
        struct sigevent ev;
        SIGEV_PULSE_INIT(&ev, drain_coid, SIGEV_PULSE_PRIO_INHERIT, IAQ_PULSE_CLIENT_WAKEUP, 0);
        if (timer_create(CLOCK_MONOTONIC, &ev, &drain_timer) == 0) {
            struct itimerspec its;
            memset(&its, 0, sizeof(its));
            its.it_value.tv_nsec    = 25000000L; /* 25 ms */
            its.it_interval.tv_nsec = 25000000L;
            if (timer_settime(drain_timer, 0, &its, NULL) == 0) {
                timer_ok = 1;
            } else {
                (void)timer_delete(drain_timer);
            }
        }
    }

    uint32_t popped_total = 0U;
    uint32_t crc_ok_count = 0U;
    uint32_t crc_fail_count = 0U;
    uint64_t end_ns = iaq_monotonic_ns() + 1500000000ULL; /* 1.5 s */
    int use_lock = sub.race_unlocked ? 0 : 1;

    while (iaq_monotonic_ns() < end_ns && !g_shutdown_req) {
        if (timer_ok) {
            struct _pulse pulse;
            if (MsgReceivePulse(drain_chid, &pulse, sizeof(pulse), NULL) == -1 && errno != EINTR) {
                break;
            }
        } else {
            (void)sched_yield();
        }

        iaq_packet_t pkt;
        while (rb_pop_verbatim(&rb, &pkt, use_lock) != 0) {
            popped_total++;
            if (pkt.crc32 == iaq_packet_crc32(&pkt)) {
                crc_ok_count++;
            } else {
                crc_fail_count++;
            }
        }
    }

    /* Clean shutdown and join */
    ctx.running = 0;
    sensors_join(sensor_tids);

    /* Drain any residual buffered packets after threads stop */
    iaq_packet_t rem;
    while (rb_pop_verbatim(&rb, &rem, use_lock) != 0) {
        popped_total++;
        if (rem.crc32 == iaq_packet_crc32(&rem)) {
            crc_ok_count++;
        } else {
            crc_fail_count++;
        }
    }

    if (timer_ok) {
        (void)timer_delete(drain_timer);
    }
    if (drain_coid != -1) {
        (void)ConnectDetach(drain_coid);
    }
    if (drain_chid != -1) {
        (void)ChannelDestroy(drain_chid);
    }

    uint64_t hb_co2 = atomic_load(&ctx.heartbeats[WD_THR_CO2]);
    uint64_t hb_pm25 = atomic_load(&ctx.heartbeats[WD_THR_PM25]);
    uint64_t hb_th = atomic_load(&ctx.heartbeats[WD_THR_TEMP_HUM]);
    uint32_t co2_alerts = (uint32_t)atomic_load(&sub.co2_alerts);

    int p3_ok = (popped_total > 0U) &&
                (use_lock ? (crc_fail_count == 0U) : 1) &&
                (hb_co2 > 0U) && (hb_pm25 > 0U) && (hb_th > 0U) &&
                (co2_alerts > 0U);

    printf("[PHASE3] popped=%" PRIu32 " (crc_ok=%" PRIu32 ", crc_fail=%" PRIu32 "), "
           "hb[co2=%" PRIu64 ", pm25=%" PRIu64 ", th=%" PRIu64 "], "
           "co2_alerts=%" PRIu32 ", co2_lag=%" PRIu32 " samples (%.1f ms) -> %s\n",
           popped_total, crc_ok_count, crc_fail_count,
           hb_co2, hb_pm25, hb_th,
           co2_alerts, sub.last_co2_lag_samples, sub.last_co2_lag_ms,
           p3_ok ? "PASS" : "FAIL");

    (void)sem_destroy(&ctx.sem_med_start);
    (void)pthread_cond_destroy(&ctx.wake_cond);
    (void)pthread_mutex_destroy(&ctx.wake_mutex);
    iaq_sync_destroy(&ctx.state_lock);

    return p3_ok ? 0 : -1;
}

int main(int argc, char *argv[])
{
    cli_config_t cfg;
    int parse_rc = parse_cli(argc, argv, &cfg);
    if (parse_rc > 0) {
        return EXIT_SUCCESS;
    }
    if (parse_rc < 0) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    int sig_rc = install_signal_handlers();
    if (sig_rc != 0) {
        fprintf(stderr, "Error: failed to install signal handlers: %d (%s)\n",
                sig_rc, strerror(sig_rc));
        return EXIT_FAILURE;
    }

    if (run_phase0_self_check(&cfg) != 0) {
        fprintf(stderr, "Phase 0 self-check FAILED.\n");
        return EXIT_FAILURE;
    }

    if (run_phase1_self_check() != 0) {
        fprintf(stderr, "Phase 1 self-check FAILED.\n");
        return EXIT_FAILURE;
    }

    if (run_phase2_self_check(cfg.count) != 0) {
        fprintf(stderr, "Phase 2 self-check FAILED.\n");
        return EXIT_FAILURE;
    }

    if (cfg.run_sensors && run_phase3_live_sensors(&cfg) != 0) {
        fprintf(stderr, "Phase 3 live sensor run FAILED.\n");
        return EXIT_FAILURE;
    }

    printf("Phase 0 + 1 + 2 + 3 self-checks completed cleanly (shutdown_req=%d).\n",
           (int)g_shutdown_req);
    return EXIT_SUCCESS;
}
