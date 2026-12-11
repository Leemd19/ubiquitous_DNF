#ifndef IAQ_FILTER_H
#define IAQ_FILTER_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define IAQ_FILTER_DEFAULT_WINDOW 5U
#define IAQ_FILTER_MAX_WINDOW     16U

/*
 * Zero-allocation fixed-capacity N-sample moving-average filter (FR-SEN-04).
 */
typedef struct {
    float    samples[IAQ_FILTER_MAX_WINDOW];
    uint32_t window_size;
    uint32_t count;
    uint32_t head;
} iaq_ma_filter_t;

/*
 * Filter-lag tracker (FR-SEN-04):
 * Tracks raw threshold crossing vs. filtered threshold crossing separately
 * from hard real-time actuator detection-to-actuation latency (R1).
 */
typedef struct {
    float    threshold;
    int      raw_crossed;
    int      filtered_crossed;
    uint32_t raw_cross_sample;
    uint32_t filtered_cross_sample;
    uint64_t raw_cross_ns;
    uint64_t filtered_cross_ns;
    uint32_t filter_lag_samples;
    double   filter_lag_ms;
} iaq_lag_tracker_t;

void  iaq_filter_init(iaq_ma_filter_t *f, uint32_t window_size);
float iaq_filter_update(iaq_ma_filter_t *f, float raw_sample);
void  iaq_filter_reset(iaq_ma_filter_t *f);

void iaq_lag_tracker_init(iaq_lag_tracker_t *t, float threshold);
void iaq_lag_tracker_reset(iaq_lag_tracker_t *t);

/*
 * Observe one (raw, filtered) sample pair at sample_idx and monotonic ts_ns.
 * Returns 1 on the sample where filtered_val first crosses > threshold after
 * raw_val crossed > threshold (updating filter_lag_samples & filter_lag_ms),
 * or 0 otherwise.
 */
int iaq_lag_tracker_observe(iaq_lag_tracker_t *t,
                            uint32_t           sample_idx,
                            uint64_t           ts_ns,
                            float              raw_val,
                            float              filtered_val);

#ifdef __cplusplus
}
#endif

#endif /* IAQ_FILTER_H */
