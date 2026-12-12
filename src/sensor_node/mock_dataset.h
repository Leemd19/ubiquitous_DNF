#ifndef IAQ_MOCK_DATASET_H
#define IAQ_MOCK_DATASET_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Gan's local pre-integration mock dataset & deterministic pseudo-noise helper
 * (FR-SEN-03, FR-SEN-04, FR-ACT-02, TC-02).
 * Uses a self-contained LCG with explicit state (no global rand() state).
 */

typedef struct {
    uint32_t state;
} iaq_lcg_t;

typedef struct {
    float co2_ppm;
    float pm25_ugm3;
    float temp_c;
    float humidity_pct;
} iaq_mock_sample_t;

typedef enum {
    MOCK_PROFILE_NORMAL     = 0,
    MOCK_PROFILE_CO2_SPIKE  = 1,
    MOCK_PROFILE_PM25_SPIKE = 2,
    MOCK_PROFILE_COMFORT    = 3,
    MOCK_PROFILE_PI_BATCH   = 4
} iaq_mock_profile_t;

#define IAQ_MOCK_DEFAULT_SEED       0x514E5838U
#define IAQ_MOCK_PI_CYCLE_LEN       16U /* 5 safe + 5 spike + 6 recovery samples */
#define IAQ_MOCK_PI_DEFAULT_CYCLES  50U /* TC-02: 50 consecutive cycles */

static inline void iaq_lcg_init(iaq_lcg_t *rng, uint32_t seed)
{
    if (rng == NULL) {
        return;
    }
    rng->state = (seed != 0U) ? seed : IAQ_MOCK_DEFAULT_SEED;
}

/* Deterministic pseudo-random noise in [-amplitude, +amplitude] */
static inline float iaq_lcg_noise(iaq_lcg_t *rng, float amplitude)
{
    if (rng == NULL || amplitude == 0.0f) {
        return 0.0f;
    }
    rng->state = (1664525U * rng->state) + 1013904223U;
    float unit = ((float)(rng->state >> 8) / 8388607.5f) - 1.0f;
    return unit * amplitude;
}

/* Profile 1: Safe nominal baseline (CO2 ~550 ppm, PM2.5 ~12 ug/m3, Temp 24 C, RH 50%) */
static const iaq_mock_sample_t MOCK_DATASET_NORMAL[] = {
    { 548.0f, 11.8f, 24.0f, 50.0f },
    { 552.0f, 12.1f, 24.1f, 50.2f },
    { 550.0f, 12.0f, 24.0f, 49.8f },
    { 549.0f, 11.9f, 23.9f, 50.1f },
    { 551.0f, 12.2f, 24.0f, 50.0f },
    { 550.0f, 12.0f, 24.0f, 50.0f },
    { 548.0f, 11.9f, 24.1f, 49.9f },
    { 552.0f, 12.1f, 24.0f, 50.1f }
};

/*
 * Profile 2: CO2 step spike (> 1000 ppm) and recovery (< 900 ppm for >= 5 filtered samples).
 * With N=5 moving average:
 *   - Samples 0..4:  550 ppm (primed normal)
 *   - Sample 5:     1350 ppm -> raw crosses > 1000 ppm (filtered = 710 ppm)
 *   - Sample 6:     1350 ppm -> filtered = 870 ppm
 *   - Sample 7:     1350 ppm -> filtered = 1030 ppm > 1000 ppm (lag = 2 samples = 100 ms @ T=50ms)
 *   - Samples 8..9: 1350 ppm (hold in ALERT)
 *   - Samples 10..17: 550 ppm -> filtered drops < 900 ppm on samples 12..17 (6 consecutive samples)
 */
static const iaq_mock_sample_t MOCK_DATASET_CO2_SPIKE[] = {
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 0 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 1 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 2 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 3 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 4 */
    { 1350.0f, 12.0f, 24.0f, 50.0f }, /* 5: raw crossing */
    { 1350.0f, 12.0f, 24.0f, 50.0f }, /* 6 */
    { 1350.0f, 12.0f, 24.0f, 50.0f }, /* 7: filtered crossing (1030 ppm) */
    { 1350.0f, 12.0f, 24.0f, 50.0f }, /* 8 */
    { 1350.0f, 12.0f, 24.0f, 50.0f }, /* 9 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 10 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 11 */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 12: filtered 870 < 900 (#1) */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 13: filtered 710 < 900 (#2) */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 14: filtered 550 < 900 (#3) */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 15: filtered 550 < 900 (#4) */
    {  550.0f, 12.0f, 24.0f, 50.0f }, /* 16: filtered 550 < 900 (#5) */
    {  550.0f, 12.0f, 24.0f, 50.0f }  /* 17: filtered 550 < 900 (#6) */
};

/*
 * Profile 3: PM2.5 step spike (> 35 ug/m3) and recovery (< 30 ug/m3 for >= 5 filtered samples).
 * With N=5 moving average:
 *   - Samples 0..4: 12.0 ug/m3
 *   - Sample 5:     58.0 ug/m3 -> raw crosses > 35.0 (filtered = 21.2)
 *   - Sample 6:     58.0 ug/m3 -> filtered = 30.4
 *   - Sample 7:     58.0 ug/m3 -> filtered = 39.6 > 35.0 (lag = 2 samples = 100 ms @ T=50ms)
 *   - Samples 10..17: 12.0 ug/m3 -> filtered drops < 30.0 on samples 13..17 (5 consecutive samples)
 */
static const iaq_mock_sample_t MOCK_DATASET_PM25_SPIKE[] = {
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 0 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 1 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 2 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 3 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 4 */
    { 550.0f, 58.0f, 24.0f, 50.0f }, /* 5: raw crossing */
    { 550.0f, 58.0f, 24.0f, 50.0f }, /* 6 */
    { 550.0f, 58.0f, 24.0f, 50.0f }, /* 7: filtered crossing (39.6 ug/m3) */
    { 550.0f, 58.0f, 24.0f, 50.0f }, /* 8 */
    { 550.0f, 58.0f, 24.0f, 50.0f }, /* 9 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 10 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 11 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 12 */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 13: filtered 21.2 < 30.0 (#1) */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 14: filtered 12.0 < 30.0 (#2) */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 15: filtered 12.0 < 30.0 (#3) */
    { 550.0f, 12.0f, 24.0f, 50.0f }, /* 16: filtered 12.0 < 30.0 (#4) */
    { 550.0f, 12.0f, 24.0f, 50.0f }  /* 17: filtered 12.0 < 30.0 (#5) */
};

/* Profile 4: Context-aware comfort condition (CO2/PM2.5 safe, Temp > 30 C & RH > 70%) */
static const iaq_mock_sample_t MOCK_DATASET_COMFORT[] = {
    { 550.0f, 12.0f, 32.0f, 76.0f },
    { 552.0f, 12.1f, 32.1f, 76.2f },
    { 549.0f, 11.9f, 31.9f, 75.8f },
    { 550.0f, 12.0f, 32.0f, 76.0f },
    { 551.0f, 12.0f, 32.2f, 76.4f },
    { 550.0f, 12.0f, 32.0f, 76.0f },
    { 548.0f, 11.8f, 31.8f, 75.9f },
    { 550.0f, 12.0f, 32.0f, 76.1f }
};

#define MOCK_DATASET_NORMAL_LEN     (sizeof(MOCK_DATASET_NORMAL) / sizeof(MOCK_DATASET_NORMAL[0]))
#define MOCK_DATASET_CO2_SPIKE_LEN  (sizeof(MOCK_DATASET_CO2_SPIKE) / sizeof(MOCK_DATASET_CO2_SPIKE[0]))
#define MOCK_DATASET_PM25_SPIKE_LEN (sizeof(MOCK_DATASET_PM25_SPIKE) / sizeof(MOCK_DATASET_PM25_SPIKE[0]))
#define MOCK_DATASET_COMFORT_LEN    (sizeof(MOCK_DATASET_COMFORT) / sizeof(MOCK_DATASET_COMFORT[0]))

/*
 * Profile 5: Deterministic generator for TC-02 (50 consecutive spike -> hold -> reset cycles).
 * Each cycle spans IAQ_MOCK_PI_CYCLE_LEN (16) samples:
 *   - phase 0..4:   550 ppm (safe)
 *   - phase 5..9:  1350 ppm (spike -> crosses > 1000 ppm with N=5 filter)
 *   - phase 10..15: 550 ppm (resets < 900 ppm cleanly before next cycle)
 * After max_cycles complete, holds safe nominal 550 ppm.
 */
static inline iaq_mock_sample_t iaq_mock_pi_batch_sample(uint32_t sample_idx, uint32_t max_cycles)
{
    iaq_mock_sample_t s = { 550.0f, 12.0f, 24.0f, 50.0f };
    uint32_t total_cycles = (max_cycles == 0U) ? IAQ_MOCK_PI_DEFAULT_CYCLES : max_cycles;
    uint32_t cycle = sample_idx / IAQ_MOCK_PI_CYCLE_LEN;
    uint32_t phase = sample_idx % IAQ_MOCK_PI_CYCLE_LEN;

    if (cycle < total_cycles && phase >= 5U && phase < 10U) {
        s.co2_ppm = 1350.0f;
    }

    return s;
}

static inline iaq_mock_sample_t iaq_mock_get_sample(iaq_mock_profile_t profile,
                                                    uint32_t           sample_idx,
                                                    uint32_t           max_cycles)
{
    switch (profile) {
    case MOCK_PROFILE_CO2_SPIKE:
        return MOCK_DATASET_CO2_SPIKE[sample_idx % MOCK_DATASET_CO2_SPIKE_LEN];
    case MOCK_PROFILE_PM25_SPIKE:
        return MOCK_DATASET_PM25_SPIKE[sample_idx % MOCK_DATASET_PM25_SPIKE_LEN];
    case MOCK_PROFILE_COMFORT:
        return MOCK_DATASET_COMFORT[sample_idx % MOCK_DATASET_COMFORT_LEN];
    case MOCK_PROFILE_PI_BATCH:
        return iaq_mock_pi_batch_sample(sample_idx, max_cycles);
    case MOCK_PROFILE_NORMAL:
    default:
        return MOCK_DATASET_NORMAL[sample_idx % MOCK_DATASET_NORMAL_LEN];
    }
}

#ifdef __cplusplus
}
#endif

#endif /* IAQ_MOCK_DATASET_H */
