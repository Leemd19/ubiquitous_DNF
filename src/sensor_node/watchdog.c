/*
 * src/sensor_node/watchdog.c
 * Member 2 (Tan) — Hard Real-Time Actuator & Safety Lead
 *
 * Implements:
 *   - FR-ACT-05: Periodic watchdog_thr (T=200ms, P=22, SCHED_FIFO) using
 *                drift-free POSIX timer_create(CLOCK_MONOTONIC) + QNX pulse.
 *                If any monitored thread misses 2 consecutive intervals (400ms),
 *                records WATCHDOG_TIMEOUT and forces HVAC to fail-safe ON.
 *   - FR-ACT-06: Fully local inside sensor_node (zero IPC dependency on broker).
 *   - NFR-03:    Clean timer, connection, and channel teardown on SIGINT/SIGTERM.
 */

#include "sensor_node_ctx.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/neutrino.h>
#include <sys/siginfo.h>
#include <time.h>

const char *wd_thread_name(wd_thread_id_t id) {
    switch (id) {
        case WD_THR_CO2:      return "co2_sensor_thr";
        case WD_THR_PM25:     return "pm25_sensor_thr";
        case WD_THR_TEMP_HUM: return "temp_hum_sensor_thr";
        case WD_THR_ACTUATOR: return "actuator_ctrl_thr";
        default:              return "unknown_thr";
    }
}

void *watchdog_thr(void *arg) {
    sensor_node_ctx_t *ctx = (sensor_node_ctx_t *)arg;

    if (ctx->pin_core0) {
        iaq_pin_to_core0();
    }

    int chid = ChannelCreate(0);
    if (chid == -1) {
        return NULL;
    }

    int coid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    if (coid == -1) {
        ChannelDestroy(chid);
        return NULL;
    }

    struct sigevent sev;
    SIGEV_PULSE_INIT(&sev, coid, IAQ_PRIO_WATCHDOG, IAQ_PULSE_WATCHDOG_TIMER, 0);

    timer_t timer_id;
    if (timer_create(CLOCK_MONOTONIC, &sev, &timer_id) == -1) {
        ConnectDetach(coid);
        ChannelDestroy(chid);
        return NULL;
    }

    struct itimerspec its;
    its.it_value.tv_sec     = 0;
    its.it_value.tv_nsec    = (long)IAQ_WATCHDOG_PERIOD_MS * 1000000L;
    its.it_interval.tv_sec  = 0;
    its.it_interval.tv_nsec = (long)IAQ_WATCHDOG_PERIOD_MS * 1000000L;

    if (timer_settime(timer_id, 0, &its, NULL) == -1) {
        timer_delete(timer_id);
        ConnectDetach(coid);
        ChannelDestroy(chid);
        return NULL;
    }

    uint64_t last_hb[WD_THR_COUNT];
    uint32_t missed[WD_THR_COUNT];
    bool     timed_out[WD_THR_COUNT];

    for (int i = 0; i < WD_THR_COUNT; ++i) {
        last_hb[i]   = atomic_load(&ctx->heartbeats[i]);
        missed[i]    = 0;
        timed_out[i] = false;
    }

    struct _pulse pulse;
    while (ctx->running) {
        int rc = MsgReceivePulse(chid, &pulse, sizeof(pulse), NULL);
        if (rc == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (!ctx->running) {
            break;
        }
        if (pulse.code != IAQ_PULSE_WATCHDOG_TIMER) {
            continue;
        }

        for (int i = 0; i < WD_THR_COUNT; ++i) {
            if (!atomic_load(&ctx->wd_monitor_mask[i])) {
                continue;
            }

            uint64_t cur_hb = atomic_load(&ctx->heartbeats[i]);
            if (cur_hb == last_hb[i]) {
                missed[i]++;
                if (missed[i] >= IAQ_WATCHDOG_MAX_MISSES && !timed_out[i]) {
                    timed_out[i] = true;
                    atomic_store(&ctx->failsafe_active, true);
                    ctx->hvac_mode = HVAC_FAILSAFE_ON;

                    if (ctx->wd_event_count < IAQ_MAX_WD_EVENTS) {
                        watchdog_event_t *ev = &ctx->wd_events[ctx->wd_event_count++];
                        ev->detected_ns      = iaq_monotonic_ns();
                        ev->thread_id        = (wd_thread_id_t)i;
                        ev->missed_intervals = missed[i];
                    }
                }
            } else {
                last_hb[i]   = cur_hb;
                missed[i]    = 0;
                timed_out[i] = false;
            }
        }
    }

    timer_delete(timer_id);
    ConnectDetach(coid);
    ChannelDestroy(chid);
    return NULL;
}

void watchdog_print_summary(const sensor_node_ctx_t *ctx) {
    if (!ctx) {
        return;
    }
    printf("\n=== [WATCHDOG] Liveness & Fail-Safe Summary ===\n");
    printf("  Fail-Safe Active : %s | HVAC Mode: %s\n",
           atomic_load(&ctx->failsafe_active) ? "YES" : "NO",
           hvac_mode_str(ctx->hvac_mode));
    printf("  Timeout Events   : %u\n", ctx->wd_event_count);

    for (uint32_t i = 0; i < ctx->wd_event_count; ++i) {
        const watchdog_event_t *ev = &ctx->wd_events[i];
        double latency_ms = 0.0;
        if (ctx->wd_stall_start_ns > 0 && ev->detected_ns >= ctx->wd_stall_start_ns) {
            latency_ms = (double)(ev->detected_ns - ctx->wd_stall_start_ns) / 1e6;
        }
        printf("  [WATCHDOG_TIMEOUT] thread=%s missed=%u detection_latency=%.2f ms\n",
               wd_thread_name(ev->thread_id),
               ev->missed_intervals,
               latency_ms);
    }
}
