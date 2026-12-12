/*
 * src/sensor_node/main.c
 * Process 1 (sensor_node) entry point, CLI flags, SIGINT/SIGTERM teardown,
 * Phase 0-3 sensor/filter/ring-buffer self-checks (Gan), and deterministic
 * verification harnesses for TC-01, TC-02, TC-06, TC-07 (Tan).
 *
 * Shared hot-spot file: keep changes minimal and additive.
 */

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
#include <unistd.h>

#include "filter.h"
#include "iaq_protocol.h"
#include "mock_dataset.h"
#include "ring_buffer.h"
#include "sensor_node_ctx.h"
#include "sensors.h"

typedef enum {
    TEST_MODE_NONE     = 0,
    TEST_MODE_PI       = 1,
    TEST_MODE_RACE     = 2,
    TEST_MODE_WATCHDOG = 3,
    TEST_MODE_AUTONOMY = 4,
    TEST_MODE_PROBE_PI = 5,
    TEST_MODE_LIVE     = 6
} test_mode_t;

typedef struct {
    int         is_baseline;
    test_mode_t test_mode;
    uint32_t    cycles;
    uint32_t    count;
    uint32_t    duration_sec;
    int         run_sensors;
    const char *csv_path;
    bool        force_sem;
} cli_config_t;

static volatile sig_atomic_t g_shutdown_req = 0;
static sensor_node_ctx_t    *g_ctx          = NULL;
static iaq_ring_buffer_t    *g_live_rb      = NULL;

static void handle_shutdown_signal(int signo)
{
    (void)signo;
    g_shutdown_req = 1;
    if (g_ctx != NULL) {
        g_ctx->running = 0;
    }
    local_drain_wake_shutdown();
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
    printf("Usage: %s [options]\n"
           "  --mode=baseline|resolution                               Sync mode (default: resolution)\n"
           "  --test=none|live|pi|race|watchdog|autonomy|probe-pi      Test scenario (default: none)\n"
           "  --cycles=<N>                                             Cycle count (default: 50 res / 10 base PI)\n"
           "  --count=<N>                                              Packet count for race preview (default: 200)\n"
           "  --duration=<sec>                                         Auto-stop --test=live after N seconds\n"
           "  --csv=<filepath>                                         Export PI timing CSV\n"
           "  --force-sem                                              Use binary sem_t fallback in baseline mode\n"
           "  --run-sensors                                            Run Phase 3 live sensor threads\n",
           prog);
}

static int parse_cli(int argc, char *argv[], cli_config_t *cfg)
{
    cfg->is_baseline  = 0;
    cfg->test_mode    = TEST_MODE_NONE;
    cfg->cycles       = 0U;
    cfg->count        = 200U;
    cfg->duration_sec = 0U;
    cfg->run_sensors  = 1;
    cfg->csv_path     = NULL;
    cfg->force_sem    = false;

    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];

        if (strcmp(arg, "--help") == 0 || strcmp(arg, "-h") == 0) {
            print_usage(argv[0]);
            return 1;
        } else if (strcmp(arg, "--run-sensors") == 0) {
            cfg->run_sensors = 1;
        } else if (strcmp(arg, "--force-sem") == 0) {
            cfg->force_sem = true;
        } else if (strncmp(arg, "--csv=", 6) == 0) {
            cfg->csv_path = arg + 6;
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
            } else if (strcmp(val, "watchdog") == 0) {
                cfg->test_mode = TEST_MODE_WATCHDOG;
            } else if (strcmp(val, "autonomy") == 0) {
                cfg->test_mode = TEST_MODE_AUTONOMY;
            } else if (strcmp(val, "probe-pi") == 0) {
                cfg->test_mode = TEST_MODE_PROBE_PI;
            } else if (strcmp(val, "live") == 0) {
                cfg->test_mode = TEST_MODE_LIVE;
            } else {
                fprintf(stderr, "Error: invalid --test value '%s'\n", val);
                return -1;
            }
        } else if (strncmp(arg, "--duration=", 11) == 0) {
            if (parse_u32_positive(arg + 11, &cfg->duration_sec) != 0) {
                fprintf(stderr, "Error: invalid --duration value '%s'\n", arg + 11);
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
    case TEST_MODE_WATCHDOG:
        return "watchdog";
    case TEST_MODE_AUTONOMY:
        return "autonomy";
    case TEST_MODE_PROBE_PI:
        return "probe-pi";
    case TEST_MODE_LIVE:
        return "live";
    case TEST_MODE_NONE:
    default:
        return "none";
    }
}

static float abs_f32(float x)
{
    return (x < 0.0f) ? -x : x;
}

/* Busy-wait helper (monotonic ns) — used ONLY in synthetic fault loops */
static void busy_spin_ms(double ms)
{
    uint64_t end_ns = iaq_monotonic_ns() + (uint64_t)(ms * 1e6);
    volatile uint64_t spin = 0;
    while (iaq_monotonic_ns() < end_ns) {
        spin++;
    }
    (void)spin;
}

static int spawn_rt_thread(pthread_t *tid, int priority,
                           void *(*fn)(void *), void *arg)
{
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
 * Phase 0-3 Sensor, Filter, Ring Buffer & Live Periodic Self-Checks (Gan)
 * ========================================================================= */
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

    run_mode_t mode = cfg->is_baseline ? RUN_MODE_BASELINE : RUN_MODE_RESOLUTION;
    sync_proto_t proto = SYNC_PROTO_PI_MUTEX;
    if (cfg->is_baseline) {
        proto = cfg->force_sem ? SYNC_PROTO_BINARY_SEM : SYNC_PROTO_NONE_MUTEX;
    }

    if (sensor_node_ctx_init(&ctx, mode, proto) != 0) {
        fprintf(stderr, "[PHASE3] sensor_node_ctx_init failed\n");
        return -1;
    }
    g_ctx = &ctx;

    rb_init(&rb, &ctx.state_lock);
    sensors_init(&sub, &ctx, &rb, MOCK_PROFILE_CO2_SPIKE, cfg->cycles, 0.0f);
    sub.pi_fault_armed = (cfg->test_mode == TEST_MODE_PI) ? 1 : 0;
    sub.race_unlocked  = (cfg->is_baseline && cfg->test_mode == TEST_MODE_RACE) ? 1 : 0;
    sub.inject_yield   = sub.race_unlocked;

    int rc = sensors_start(&sub, sensor_tids);
    if (rc != 0) {
        fprintf(stderr, "[PHASE3] sensors_start failed: %d (%s)\n", rc, strerror(rc));
        g_ctx = NULL;
        sensor_node_ctx_destroy(&ctx);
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

    g_ctx = NULL;
    sensor_node_ctx_destroy(&ctx);

    return p3_ok ? 0 : -1;
}

/* =========================================================================
 * Scenario 1 (TC-01 / TC-02): Deterministic Priority Inversion Harness (Tan)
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

static void *pi_low_thr(void *arg)
{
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

static void *pi_med_thr(void *arg)
{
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
                       const char *csv_path)
{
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
        g_ctx = NULL;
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
        g_ctx = NULL;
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
static int run_pi_probe(void)
{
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
static void *sim_co2_stall_thr(void *arg)
{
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

static int run_watchdog_test(void)
{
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
static int run_autonomy_comfort_test(void)
{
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

/* =========================================================================
 * Full 3-Member Integrated Process 1 Daemon (--test=live: Gan + Tan + Lee)
 * ========================================================================= */
static int live_rb_pop_adapter(sensor_node_ctx_t *ctx, iaq_packet_t *out_pkt)
{
    (void)ctx;
    if (g_live_rb == NULL || out_pkt == NULL) {
        return -1;
    }
    return (rb_pop_verbatim(g_live_rb, out_pkt, 0) != 0) ? 0 : -1;
}

static int run_live_integrated_node(const cli_config_t *cfg)
{
    run_mode_t mode    = cfg->is_baseline ? RUN_MODE_BASELINE : RUN_MODE_RESOLUTION;
    sync_proto_t proto = (mode == RUN_MODE_BASELINE) ? SYNC_PROTO_NONE_MUTEX : SYNC_PROTO_PI_MUTEX;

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

    atomic_store(&ctx.wd_monitor_mask[WD_THR_CO2], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_PM25], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_TEMP_HUM], true);
    atomic_store(&ctx.wd_monitor_mask[WD_THR_ACTUATOR], true);

    printf("[SENSOR_NODE] Starting integrated Process 1 (mode=%s, race=OFF, Core 0, SCHED_FIFO)\n",
           (mode == RUN_MODE_BASELINE) ? "BASELINE" : "QNX_RESOLUTION");
    fflush(stdout);

    pthread_t thr_act, thr_wd, thr_drain;
    pthread_t sensor_tids[3];

    if (spawn_rt_thread(&thr_act, IAQ_PRIO_ACTUATOR, actuator_ctrl_thr, &ctx) != 0 ||
        spawn_rt_thread(&thr_wd, IAQ_PRIO_WATCHDOG, watchdog_thr, &ctx) != 0) {
        ctx.running = 0;
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }
    if (sensors_start(&sub, sensor_tids) != 0 ||
        spawn_rt_thread(&thr_drain, IAQ_PRIO_LOCAL_DRAIN, local_drain_thr, &ctx) != 0) {
        ctx.running = 0;
        local_drain_wake_shutdown();
        pthread_cond_signal(&ctx.wake_cond);
        pthread_join(thr_act, NULL);
        pthread_join(thr_wd, NULL);
        sensor_node_ctx_destroy(&ctx);
        return 1;
    }

    uint64_t start_ns = iaq_monotonic_ns();
    struct timespec poll_ts = {0, 100000000L};
    while (ctx.running && !g_shutdown_req) {
        nanosleep(&poll_ts, NULL);
        if (cfg->duration_sec > 0U) {
            uint64_t elapsed_s = (iaq_monotonic_ns() - start_ns) / 1000000000ULL;
            if (elapsed_s >= (uint64_t)cfg->duration_sec) {
                break;
            }
        }
    }

    ctx.running = 0;
    local_drain_wake_shutdown();
    sensors_join(sensor_tids);
    pthread_join(thr_drain, NULL);

    pthread_mutex_lock(&ctx.wake_mutex);
    pthread_cond_signal(&ctx.wake_cond);
    pthread_mutex_unlock(&ctx.wake_mutex);
    pthread_join(thr_act, NULL);
    pthread_join(thr_wd, NULL);

    actuator_print_summary(&ctx, "LIVE INTEGRATED RUN");
    watchdog_print_summary(&ctx);
    local_drain_print_summary();

    if (cfg->csv_path && cfg->csv_path[0] != '\0') {
        actuator_write_csv(&ctx, cfg->csv_path);
    }

    local_drain_set_pop_fn(NULL);
    g_live_rb = NULL;
    g_ctx     = NULL;
    sensor_node_ctx_destroy(&ctx);
    return 0;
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

    iaq_pin_to_core0();

    if (cfg.test_mode == TEST_MODE_LIVE) {
        return run_live_integrated_node(&cfg);
    }
    if (cfg.test_mode == TEST_MODE_PROBE_PI) {
        return run_pi_probe();
    }
    if (cfg.test_mode == TEST_MODE_WATCHDOG) {
        return run_watchdog_test();
    }
    if (cfg.test_mode == TEST_MODE_AUTONOMY) {
        return run_autonomy_comfort_test();
    }
    if (cfg.test_mode == TEST_MODE_PI) {
        uint32_t cycles = (cfg.cycles > 0U)
                              ? cfg.cycles
                              : (cfg.is_baseline ? 10U : 50U);
        run_mode_t mode = cfg.is_baseline ? RUN_MODE_BASELINE : RUN_MODE_RESOLUTION;
        sync_proto_t proto = SYNC_PROTO_PI_MUTEX;
        if (mode == RUN_MODE_BASELINE) {
            proto = cfg.force_sem ? SYNC_PROTO_BINARY_SEM : SYNC_PROTO_NONE_MUTEX;
        }
        return run_pi_test(mode, proto, cycles, cfg.csv_path);
    }

    if (cfg.cycles == 0U) {
        cfg.cycles = 50U;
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
