#ifndef IAQ_SENSORS_H
#define IAQ_SENSORS_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

#include "filter.h"
#include "iaq_protocol.h"
#include "mock_dataset.h"
#include "ring_buffer.h"
#include "sensor_node_ctx.h"

#ifdef __cplusplus
extern "C" {
#endif

#define IAQ_CO2_PERIOD_MS         50U
#define IAQ_PM25_PERIOD_MS        50U
#define IAQ_TEMP_HUM_PERIOD_MS    100U
#define IAQ_ALERT_REFRESH_NS      500000000ULL /* <= 500 ms refresh while in ALERT (FR-SEN-06) */
#define IAQ_PI_FAULT_BURST_NS     20000000ULL  /* 20 ms mutex-free CPU burst (VER-01/VER-02) */

/*
 * P1 (Gan Rui En) Sensor Subsystem State.
 * Owns per-channel filters, lag trackers, mock profile config, and fault hooks.
 */
typedef struct {
    sensor_node_ctx_t   *ctx;
    iaq_ring_buffer_t   *rb;

    /* Mock dataset profile & noise settings */
    iaq_mock_profile_t   profile;
    uint32_t             max_cycles;
    float                noise_amp;

    /* Fault & verification hooks (TC-01..TC-06) */
    int                  pi_fault_armed;
    int                  race_unlocked;
    int                  inject_yield;
    volatile int         fault_stall_co2;

    /* Monotonic packet & alert counters */
    atomic_uint_fast32_t seq_counter;
    atomic_uint_fast32_t alert_cycle_counter;

    /* Per-channel moving-average filters & lag trackers (FR-SEN-04) */
    iaq_ma_filter_t      filter_co2;
    iaq_ma_filter_t      filter_pm25;
    iaq_ma_filter_t      filter_temp;
    iaq_ma_filter_t      filter_hum;
    iaq_lag_tracker_t    lag_co2;
    iaq_lag_tracker_t    lag_pm25;

    /* Diagnostic counters (read outside hot loops / after join) */
    atomic_uint_fast32_t co2_samples;
    atomic_uint_fast32_t pm25_samples;
    atomic_uint_fast32_t temp_hum_samples;
    atomic_uint_fast32_t co2_alerts;
    atomic_uint_fast32_t pm25_alerts;
    atomic_uint_fast32_t pi_bursts_executed;
    uint32_t             last_co2_lag_samples;
    double               last_co2_lag_ms;
    uint32_t             last_pm25_lag_samples;
    double               last_pm25_lag_ms;
} sensor_subsystem_t;

/* Initialize filters, lag trackers, and counters (seq_counter starts at 1). */
void sensors_init(sensor_subsystem_t *sub,
                  sensor_node_ctx_t  *ctx,
                  iaq_ring_buffer_t  *rb,
                  iaq_mock_profile_t  profile,
                  uint32_t            max_cycles,
                  float               noise_amp);

/* Periodic QNX sensor thread entry points (SCHED_FIFO, Core 0 pinned). */
void *co2_sensor_thr(void *arg);
void *pm25_sensor_thr(void *arg);
void *temp_hum_sensor_thr(void *arg);

/*
 * Spawn all 3 sensor threads with PTHREAD_EXPLICIT_SCHED, SCHED_FIFO, and
 * IAQ_PRIO_CO2 (16), IAQ_PRIO_PM25 (15), IAQ_PRIO_TEMP_HUM (14).
 * Returns 0 on success, or pthread errno on failure.
 */
int  sensors_start(sensor_subsystem_t *sub, pthread_t threads[3]);
void sensors_join(pthread_t threads[3]);

#ifdef __cplusplus
}
#endif

#endif /* IAQ_SENSORS_H */
