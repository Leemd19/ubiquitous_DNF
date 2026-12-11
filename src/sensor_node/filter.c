#include "filter.h"

#include <stddef.h>
#include <string.h>

void iaq_filter_init(iaq_ma_filter_t *f, uint32_t window_size)
{
    if (f == NULL) {
        return;
    }

    memset(f, 0, sizeof(*f));

    if (window_size == 0U) {
        f->window_size = IAQ_FILTER_DEFAULT_WINDOW;
    } else if (window_size > IAQ_FILTER_MAX_WINDOW) {
        f->window_size = IAQ_FILTER_MAX_WINDOW;
    } else {
        f->window_size = window_size;
    }
}

float iaq_filter_update(iaq_ma_filter_t *f, float raw_sample)
{
    if (f == NULL || f->window_size == 0U) {
        return raw_sample;
    }

    f->samples[f->head] = raw_sample;
    f->head = (f->head + 1U) % f->window_size;
    if (f->count < f->window_size) {
        f->count++;
    }

    /* Recompute sum over bounded window (<= 16) to avoid cumulative float drift */
    float sum = 0.0f;
    for (uint32_t i = 0U; i < f->count; i++) {
        sum += f->samples[i];
    }

    return sum / (float)f->count;
}

void iaq_filter_reset(iaq_ma_filter_t *f)
{
    if (f == NULL) {
        return;
    }

    uint32_t saved_window = f->window_size;
    memset(f, 0, sizeof(*f));
    f->window_size = (saved_window == 0U) ? IAQ_FILTER_DEFAULT_WINDOW : saved_window;
}

void iaq_lag_tracker_init(iaq_lag_tracker_t *t, float threshold)
{
    if (t == NULL) {
        return;
    }

    memset(t, 0, sizeof(*t));
    t->threshold = threshold;
}

void iaq_lag_tracker_reset(iaq_lag_tracker_t *t)
{
    if (t == NULL) {
        return;
    }

    float saved_threshold = t->threshold;
    memset(t, 0, sizeof(*t));
    t->threshold = saved_threshold;
}

int iaq_lag_tracker_observe(iaq_lag_tracker_t *t,
                            uint32_t           sample_idx,
                            uint64_t           ts_ns,
                            float              raw_val,
                            float              filtered_val)
{
    if (t == NULL) {
        return 0;
    }

    if (!t->raw_crossed && raw_val > t->threshold) {
        t->raw_crossed = 1;
        t->raw_cross_sample = sample_idx;
        t->raw_cross_ns = ts_ns;
    }

    if (t->raw_crossed && !t->filtered_crossed && filtered_val > t->threshold) {
        t->filtered_crossed = 1;
        t->filtered_cross_sample = sample_idx;
        t->filtered_cross_ns = ts_ns;
        t->filter_lag_samples = (sample_idx >= t->raw_cross_sample)
                                    ? (sample_idx - t->raw_cross_sample)
                                    : 0U;
        t->filter_lag_ms = (ts_ns >= t->raw_cross_ns)
                               ? ((double)(ts_ns - t->raw_cross_ns) / 1000000.0)
                               : 0.0;
        return 1;
    }

    return 0;
}
