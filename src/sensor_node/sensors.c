#include "sensors.h"

#include <errno.h>
#include <sched.h>
#include <semaphore.h>
#include <stddef.h>
#include <string.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>
#include <time.h>

typedef struct {
    int     chid;
    int     coid;
    timer_t timer_id;
} qnx_periodic_timer_t;

static int qnx_timer_setup(qnx_periodic_timer_t *pt, uint32_t period_ms, int pulse_prio)
{
    pt->chid = ChannelCreate(0);
    if (pt->chid == -1) {
        return -1;
    }

    pt->coid = ConnectAttach(0, 0, pt->chid, _NTO_SIDE_CHANNEL, 0);
    if (pt->coid == -1) {
        (void)ChannelDestroy(pt->chid);
        pt->chid = -1;
        return -1;
    }

    struct sigevent ev;
    SIGEV_PULSE_INIT(&ev, pt->coid, (short)pulse_prio, IAQ_PULSE_SENSOR_TIMER, 0);

    if (timer_create(CLOCK_MONOTONIC, &ev, &pt->timer_id) == -1) {
        (void)ConnectDetach(pt->coid);
        (void)ChannelDestroy(pt->chid);
        pt->coid = -1;
        pt->chid = -1;
        return -1;
    }

    struct itimerspec its;
    memset(&its, 0, sizeof(its));
    its.it_value.tv_sec     = (time_t)(period_ms / 1000U);
    its.it_value.tv_nsec    = (long)((period_ms % 1000U) * 1000000UL);
    its.it_interval.tv_sec  = its.it_value.tv_sec;
    its.it_interval.tv_nsec = its.it_value.tv_nsec;

    if (timer_settime(pt->timer_id, 0, &its, NULL) == -1) {
        (void)timer_delete(pt->timer_id);
        (void)ConnectDetach(pt->coid);
        (void)ChannelDestroy(pt->chid);
        pt->coid = -1;
        pt->chid = -1;
        return -1;
    }

    return 0;
}

static void qnx_timer_teardown(qnx_periodic_timer_t *pt)
{
    if (pt == NULL) {
        return;
    }
    (void)timer_delete(pt->timer_id);
    if (pt->coid != -1) {
        (void)ConnectDetach(pt->coid);
        pt->coid = -1;
    }
    if (pt->chid != -1) {
        (void)ChannelDestroy(pt->chid);
        pt->chid = -1;
    }
}

static uint16_t compute_iaq_flags(const iaq_packet_t *st, run_mode_t run_mode)
{
    uint16_t flags = 0U;

    if (st->co2_ppm > IAQ_CO2_ALERT_PPM) {
        flags |= (uint16_t)IAQ_FLAG_CO2_ALERT;
    }
    if (st->pm25_ugm3 > IAQ_PM25_ALERT_UGM3) {
        flags |= (uint16_t)IAQ_FLAG_PM25_ALERT;
    }
    if ((flags & (uint16_t)(IAQ_FLAG_CO2_ALERT | IAQ_FLAG_PM25_ALERT)) == 0U &&
        (st->humidity_pct > IAQ_HUMIDITY_COMFORT_PCT || st->temp_c > IAQ_TEMP_COMFORT_C)) {
        flags |= (uint16_t)IAQ_FLAG_COMFORT_FAN;
    }
    if (run_mode == RUN_MODE_BASELINE) {
        flags |= (uint16_t)IAQ_FLAG_BASELINE;
    }

    return flags;
}

static void run_mutex_free_pi_burst(sensor_node_ctx_t *ctx)
{
    uint64_t end_ns = iaq_monotonic_ns() + IAQ_PI_FAULT_BURST_NS;
    while (iaq_monotonic_ns() < end_ns && ctx->running) {
        __asm__ __volatile__("" ::: "memory");
    }
}

void sensors_init(sensor_subsystem_t *sub,
                  sensor_node_ctx_t  *ctx,
                  iaq_ring_buffer_t  *rb,
                  iaq_mock_profile_t  profile,
                  uint32_t            max_cycles,
                  float               noise_amp)
{
    if (sub == NULL) {
        return;
    }

    memset(sub, 0, sizeof(*sub));
    sub->ctx        = ctx;
    sub->rb         = rb;
    sub->profile    = profile;
    sub->max_cycles = max_cycles;
    sub->noise_amp  = noise_amp;

    atomic_init(&sub->seq_counter, 1U);
    atomic_init(&sub->alert_cycle_counter, 0U);
    atomic_init(&sub->co2_samples, 0U);
    atomic_init(&sub->pm25_samples, 0U);
    atomic_init(&sub->temp_hum_samples, 0U);
    atomic_init(&sub->co2_alerts, 0U);
    atomic_init(&sub->pm25_alerts, 0U);
    atomic_init(&sub->pi_bursts_executed, 0U);

    iaq_filter_init(&sub->filter_co2, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&sub->filter_pm25, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&sub->filter_temp, IAQ_FILTER_DEFAULT_WINDOW);
    iaq_filter_init(&sub->filter_hum, IAQ_FILTER_DEFAULT_WINDOW);

    iaq_lag_tracker_init(&sub->lag_co2, IAQ_CO2_ALERT_PPM);
    iaq_lag_tracker_init(&sub->lag_pm25, IAQ_PM25_ALERT_UGM3);
}

void *co2_sensor_thr(void *arg)
{
    sensor_subsystem_t *sub = (sensor_subsystem_t *)arg;
    if (sub == NULL || sub->ctx == NULL || sub->rb == NULL) {
        return NULL;
    }

    sensor_node_ctx_t *ctx = sub->ctx;
    if (ctx->pin_core0) {
        (void)iaq_pin_to_core0();
    }

    qnx_periodic_timer_t pt;
    if (qnx_timer_setup(&pt, IAQ_CO2_PERIOD_MS, IAQ_PRIO_CO2) != 0) {
        return NULL;
    }

    iaq_lcg_t rng;
    iaq_lcg_init(&rng, IAQ_MOCK_DEFAULT_SEED ^ 0xC0200001U);

    uint32_t sample_idx = 0U;
    int in_alert = 0;
    uint64_t last_alert_ns = 0ULL;

    while (ctx->running) {
        if (sub->pi_fault_armed) {
            /*
             * Scenario 1 (VER-01/VER-02) instant-wakeup path:
             * Block on sem_timedwait_monotonic (50 ms CLOCK_MONOTONIC timeout) so
             * sem_post(&ctx->sem_med_start) from local_drain_thr (P=10) wakes
             * co2_sensor_thr (P=16) immediately mid-critical-section.
             */
            struct timespec abs_ts;
            if (clock_gettime(CLOCK_MONOTONIC, &abs_ts) != 0) {
                break;
            }
            abs_ts.tv_nsec += (long)(IAQ_CO2_PERIOD_MS * 1000000UL);
            if (abs_ts.tv_nsec >= 1000000000L) {
                abs_ts.tv_sec += abs_ts.tv_nsec / 1000000000L;
                abs_ts.tv_nsec %= 1000000000L;
            }

            int sem_rc = sem_timedwait_monotonic(&ctx->sem_med_start, &abs_ts);
            if (!ctx->running) {
                break;
            }
            if (sem_rc == 0) {
                uint64_t pi_t0_cycles = ClockCycles();
                uint64_t pi_t0_ns     = iaq_monotonic_ns();
                uint32_t cycle_id = (uint32_t)atomic_fetch_add_explicit(
                                        &sub->alert_cycle_counter, 1U, memory_order_relaxed) + 1U;
                actuator_signal_anomaly(ctx, cycle_id, pi_t0_cycles, pi_t0_ns);
                /* Execute 20 ms CPU-bound busy loop OUTSIDE state_lock */
                run_mutex_free_pi_burst(ctx);
                atomic_fetch_add_explicit(&sub->pi_bursts_executed, 1U, memory_order_relaxed);
                if (!sub->fault_stall_co2) {
                    atomic_fetch_add_explicit(&ctx->heartbeats[WD_THR_CO2], 1U, memory_order_relaxed);
                }
                continue;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == ETIMEDOUT) {
                if (!sub->fault_stall_co2) {
                    atomic_fetch_add_explicit(&ctx->heartbeats[WD_THR_CO2], 1U, memory_order_relaxed);
                }
                continue;
            }
            break;
        }

        struct _pulse pulse;
        int rc = MsgReceivePulse(pt.chid, &pulse, sizeof(pulse), NULL);
        if (rc == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (!ctx->running) {
            break;
        }

        /* Watchdog heartbeat & stall fault hook (TC-06) */
        if (!sub->fault_stall_co2) {
            atomic_fetch_add_explicit(&ctx->heartbeats[WD_THR_CO2], 1U, memory_order_relaxed);
        }

        uint64_t now_ns = iaq_monotonic_ns();
        iaq_mock_sample_t raw_s = iaq_mock_get_sample(sub->profile, sample_idx, sub->max_cycles);
        float raw_co2 = raw_s.co2_ppm + iaq_lcg_noise(&rng, sub->noise_amp);
        float filt_co2 = iaq_filter_update(&sub->filter_co2, raw_co2);

        if (iaq_lag_tracker_observe(&sub->lag_co2, sample_idx, now_ns, raw_co2, filt_co2)) {
            sub->last_co2_lag_samples = sub->lag_co2.filter_lag_samples;
            sub->last_co2_lag_ms      = sub->lag_co2.filter_lag_ms;
        }

        /* Edge-triggered anomaly detection (FR-SEN-06) */
        int should_signal = 0;
        uint64_t t0_cycles = 0ULL;
        uint64_t t0_ns = 0ULL;
        if (filt_co2 > IAQ_CO2_ALERT_PPM) {
            if (!in_alert || (now_ns - last_alert_ns) >= IAQ_ALERT_REFRESH_NS) {
                t0_cycles     = ClockCycles();
                t0_ns         = iaq_monotonic_ns();
                in_alert      = 1;
                last_alert_ns = t0_ns;
                should_signal = 1;
            }
        } else if (filt_co2 < IAQ_CO2_CLEAR_PPM) {
            in_alert = 0;
            iaq_lag_tracker_reset(&sub->lag_co2);
        }

        int use_lock = sub->race_unlocked ? 0 : 1;
        iaq_packet_t pkt;
        memset(&pkt, 0, sizeof(pkt));

        if (use_lock) {
            (void)iaq_sync_lock(&ctx->state_lock);
        }
        ctx->latest_state.co2_ppm = filt_co2;
        pkt.co2_ppm      = ctx->latest_state.co2_ppm;
        pkt.pm25_ugm3    = ctx->latest_state.pm25_ugm3;
        pkt.temp_c       = ctx->latest_state.temp_c;
        pkt.humidity_pct = ctx->latest_state.humidity_pct;
        pkt.flags        = compute_iaq_flags(&ctx->latest_state, ctx->run_mode);
        ctx->latest_state.flags = pkt.flags;
        if (use_lock) {
            (void)iaq_sync_unlock(&ctx->state_lock);
        }

        pkt.timestamp_ns   = now_ns;
        pkt.trigger_cycles = t0_cycles;
        pkt.seq_num        = (uint32_t)atomic_fetch_add_explicit(
                                 &sub->seq_counter, 1U, memory_order_relaxed);
        pkt.auth_token     = IAQ_AUTH_TOKEN;
        pkt.msg_type       = (uint16_t)MSG_IAQ_SUBMIT;

        rb_push_with_crc(sub->rb, &pkt, use_lock, sub->inject_yield);

        if (should_signal) {
            uint32_t cycle_id = (uint32_t)atomic_fetch_add_explicit(
                                    &sub->alert_cycle_counter, 1U, memory_order_relaxed) + 1U;
            actuator_signal_anomaly(ctx, cycle_id, t0_cycles, t0_ns);
            atomic_fetch_add_explicit(&sub->co2_alerts, 1U, memory_order_relaxed);
        }

        atomic_fetch_add_explicit(&sub->co2_samples, 1U, memory_order_relaxed);
        sample_idx++;
    }

    qnx_timer_teardown(&pt);
    return NULL;
}

void *pm25_sensor_thr(void *arg)
{
    sensor_subsystem_t *sub = (sensor_subsystem_t *)arg;
    if (sub == NULL || sub->ctx == NULL || sub->rb == NULL) {
        return NULL;
    }

    sensor_node_ctx_t *ctx = sub->ctx;
    if (ctx->pin_core0) {
        (void)iaq_pin_to_core0();
    }

    qnx_periodic_timer_t pt;
    if (qnx_timer_setup(&pt, IAQ_PM25_PERIOD_MS, IAQ_PRIO_PM25) != 0) {
        return NULL;
    }

    iaq_lcg_t rng;
    iaq_lcg_init(&rng, IAQ_MOCK_DEFAULT_SEED ^ 0x25000002U);

    uint32_t sample_idx = 0U;
    int in_alert = 0;
    uint64_t last_alert_ns = 0ULL;

    while (ctx->running) {
        struct _pulse pulse;
        int rc = MsgReceivePulse(pt.chid, &pulse, sizeof(pulse), NULL);
        if (rc == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (!ctx->running) {
            break;
        }

        atomic_fetch_add_explicit(&ctx->heartbeats[WD_THR_PM25], 1U, memory_order_relaxed);

        uint64_t now_ns = iaq_monotonic_ns();
        iaq_mock_sample_t raw_s = iaq_mock_get_sample(sub->profile, sample_idx, sub->max_cycles);
        float raw_pm25 = raw_s.pm25_ugm3 + iaq_lcg_noise(&rng, sub->noise_amp * 0.1f);
        float filt_pm25 = iaq_filter_update(&sub->filter_pm25, raw_pm25);

        if (iaq_lag_tracker_observe(&sub->lag_pm25, sample_idx, now_ns, raw_pm25, filt_pm25)) {
            sub->last_pm25_lag_samples = sub->lag_pm25.filter_lag_samples;
            sub->last_pm25_lag_ms      = sub->lag_pm25.filter_lag_ms;
        }

        int should_signal = 0;
        uint64_t t0_cycles = 0ULL;
        uint64_t t0_ns = 0ULL;
        if (filt_pm25 > IAQ_PM25_ALERT_UGM3) {
            if (!in_alert || (now_ns - last_alert_ns) >= IAQ_ALERT_REFRESH_NS) {
                t0_cycles     = ClockCycles();
                t0_ns         = iaq_monotonic_ns();
                in_alert      = 1;
                last_alert_ns = t0_ns;
                should_signal = 1;
            }
        } else if (filt_pm25 < IAQ_PM25_CLEAR_UGM3) {
            in_alert = 0;
            iaq_lag_tracker_reset(&sub->lag_pm25);
        }

        int use_lock = sub->race_unlocked ? 0 : 1;
        iaq_packet_t pkt;
        memset(&pkt, 0, sizeof(pkt));

        if (use_lock) {
            (void)iaq_sync_lock(&ctx->state_lock);
        }
        ctx->latest_state.pm25_ugm3 = filt_pm25;
        pkt.co2_ppm      = ctx->latest_state.co2_ppm;
        pkt.pm25_ugm3    = ctx->latest_state.pm25_ugm3;
        pkt.temp_c       = ctx->latest_state.temp_c;
        pkt.humidity_pct = ctx->latest_state.humidity_pct;
        pkt.flags        = compute_iaq_flags(&ctx->latest_state, ctx->run_mode);
        ctx->latest_state.flags = pkt.flags;
        if (use_lock) {
            (void)iaq_sync_unlock(&ctx->state_lock);
        }

        pkt.timestamp_ns   = now_ns;
        pkt.trigger_cycles = t0_cycles;
        pkt.seq_num        = (uint32_t)atomic_fetch_add_explicit(
                                 &sub->seq_counter, 1U, memory_order_relaxed);
        pkt.auth_token     = IAQ_AUTH_TOKEN;
        pkt.msg_type       = (uint16_t)MSG_IAQ_SUBMIT;

        rb_push_with_crc(sub->rb, &pkt, use_lock, sub->inject_yield);

        if (should_signal) {
            uint32_t cycle_id = (uint32_t)atomic_fetch_add_explicit(
                                    &sub->alert_cycle_counter, 1U, memory_order_relaxed) + 1U;
            actuator_signal_anomaly(ctx, cycle_id, t0_cycles, t0_ns);
            atomic_fetch_add_explicit(&sub->pm25_alerts, 1U, memory_order_relaxed);
        }

        atomic_fetch_add_explicit(&sub->pm25_samples, 1U, memory_order_relaxed);
        sample_idx++;
    }

    qnx_timer_teardown(&pt);
    return NULL;
}

void *temp_hum_sensor_thr(void *arg)
{
    sensor_subsystem_t *sub = (sensor_subsystem_t *)arg;
    if (sub == NULL || sub->ctx == NULL || sub->rb == NULL) {
        return NULL;
    }

    sensor_node_ctx_t *ctx = sub->ctx;
    if (ctx->pin_core0) {
        (void)iaq_pin_to_core0();
    }

    qnx_periodic_timer_t pt;
    if (qnx_timer_setup(&pt, IAQ_TEMP_HUM_PERIOD_MS, IAQ_PRIO_TEMP_HUM) != 0) {
        return NULL;
    }

    iaq_lcg_t rng;
    iaq_lcg_init(&rng, IAQ_MOCK_DEFAULT_SEED ^ 0x7E110003U);

    uint32_t sample_idx = 0U;

    while (ctx->running) {
        struct _pulse pulse;
        int rc = MsgReceivePulse(pt.chid, &pulse, sizeof(pulse), NULL);
        if (rc == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (!ctx->running) {
            break;
        }

        atomic_fetch_add_explicit(&ctx->heartbeats[WD_THR_TEMP_HUM], 1U, memory_order_relaxed);

        uint64_t now_ns = iaq_monotonic_ns();
        iaq_mock_sample_t raw_s = iaq_mock_get_sample(sub->profile, sample_idx, sub->max_cycles);
        float raw_temp = raw_s.temp_c + iaq_lcg_noise(&rng, sub->noise_amp * 0.05f);
        float raw_hum  = raw_s.humidity_pct + iaq_lcg_noise(&rng, sub->noise_amp * 0.1f);
        float filt_temp = iaq_filter_update(&sub->filter_temp, raw_temp);
        float filt_hum  = iaq_filter_update(&sub->filter_hum, raw_hum);

        int use_lock = sub->race_unlocked ? 0 : 1;
        iaq_packet_t pkt;
        memset(&pkt, 0, sizeof(pkt));

        if (use_lock) {
            (void)iaq_sync_lock(&ctx->state_lock);
        }
        ctx->latest_state.temp_c       = filt_temp;
        ctx->latest_state.humidity_pct = filt_hum;
        pkt.co2_ppm      = ctx->latest_state.co2_ppm;
        pkt.pm25_ugm3    = ctx->latest_state.pm25_ugm3;
        pkt.temp_c       = ctx->latest_state.temp_c;
        pkt.humidity_pct = ctx->latest_state.humidity_pct;
        pkt.flags        = compute_iaq_flags(&ctx->latest_state, ctx->run_mode);
        ctx->latest_state.flags = pkt.flags;
        if (use_lock) {
            (void)iaq_sync_unlock(&ctx->state_lock);
        }

        pkt.timestamp_ns   = now_ns;
        pkt.trigger_cycles = 0ULL;
        pkt.seq_num        = (uint32_t)atomic_fetch_add_explicit(
                                 &sub->seq_counter, 1U, memory_order_relaxed);
        pkt.auth_token     = IAQ_AUTH_TOKEN;
        pkt.msg_type       = (uint16_t)MSG_IAQ_SUBMIT;

        rb_push_with_crc(sub->rb, &pkt, use_lock, sub->inject_yield);

        atomic_fetch_add_explicit(&sub->temp_hum_samples, 1U, memory_order_relaxed);
        sample_idx++;
    }

    qnx_timer_teardown(&pt);
    return NULL;
}

static int spawn_rt_thread(pthread_t *tid, int prio, void *(*entry)(void *), void *arg)
{
    pthread_attr_t attr;
    struct sched_param sp;
    int rc;

    rc = pthread_attr_init(&attr);
    if (rc != 0) {
        return rc;
    }

    rc = pthread_attr_setinheritsched(&attr, PTHREAD_EXPLICIT_SCHED);
    if (rc == 0) {
        rc = pthread_attr_setschedpolicy(&attr, SCHED_FIFO);
    }
    if (rc == 0) {
        memset(&sp, 0, sizeof(sp));
        sp.sched_priority = prio;
        rc = pthread_attr_setschedparam(&attr, &sp);
    }
    if (rc == 0) {
        rc = pthread_create(tid, &attr, entry, arg);
    }

    (void)pthread_attr_destroy(&attr);
    return rc;
}

int sensors_start(sensor_subsystem_t *sub, pthread_t threads[3])
{
    if (sub == NULL || sub->ctx == NULL || sub->rb == NULL || threads == NULL) {
        return EINVAL;
    }

    int rc = spawn_rt_thread(&threads[0], IAQ_PRIO_CO2, co2_sensor_thr, sub);
    if (rc != 0) {
        return rc;
    }

    rc = spawn_rt_thread(&threads[1], IAQ_PRIO_PM25, pm25_sensor_thr, sub);
    if (rc != 0) {
        sub->ctx->running = 0;
        (void)pthread_join(threads[0], NULL);
        return rc;
    }

    rc = spawn_rt_thread(&threads[2], IAQ_PRIO_TEMP_HUM, temp_hum_sensor_thr, sub);
    if (rc != 0) {
        sub->ctx->running = 0;
        (void)pthread_join(threads[1], NULL);
        (void)pthread_join(threads[0], NULL);
        return rc;
    }

    return 0;
}

void sensors_join(pthread_t threads[3])
{
    if (threads == NULL) {
        return;
    }
    for (int i = 0; i < 3; i++) {
        (void)pthread_join(threads[i], NULL);
    }
}
