#ifndef SENSOR_NODE_CTX_H
#define SENSOR_NODE_CTX_H

#include "iaq_protocol.h"

#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* =========================================================================
 * Execution & Synchronization Modes (Baseline vs. QNX Resolution)
 * ========================================================================= */
typedef enum {
    RUN_MODE_RESOLUTION = 0, /* PTHREAD_PRIO_INHERIT + mutex enabled */
    RUN_MODE_BASELINE   = 1  /* No PI (or sem_t fallback) / unlocked in race */
} run_mode_t;

typedef enum {
    SYNC_PROTO_PI_MUTEX    = 0, /* pthread_mutex_t with PTHREAD_PRIO_INHERIT */
    SYNC_PROTO_NONE_MUTEX  = 1, /* pthread_mutex_t with PTHREAD_PRIO_NONE    */
    SYNC_PROTO_BINARY_SEM  = 2, /* Unnamed binary sem_t (no PI fallback)     */
    SYNC_PROTO_UNLOCKED    = 3  /* No lock (Scenario 2 race baseline)        */
} sync_proto_t;

typedef struct {
    sync_proto_t    proto;
    pthread_mutex_t mutex;
    sem_t           sem;
    bool            initialized;
} iaq_sync_lock_t;

/* =========================================================================
 * Deferred Timing Record (FR-ACT-03 / NFR-04: zero I/O in hot path)
 * ========================================================================= */
#define IAQ_MAX_TIMING_RECORDS 256U

typedef struct {
    uint32_t      cycle_id;
    uint64_t      t0_cycles;
    uint64_t      t1_cycles;
    uint64_t      t2_cycles;
    uint64_t      t0_ns;
    uint64_t      t1_ns;
    uint64_t      t2_ns;
    double        c1_cycles_us;
    double        r1_cycles_us;
    double        c1_mono_us;
    double        r1_mono_us;
    bool          deadline_pass;
    hvac_mode_t   hvac_mode;
    alarm_state_t alarm_state;
} actuator_timing_record_t;

/* =========================================================================
 * Watchdog Monitored Thread Indices
 * ========================================================================= */
typedef enum {
    WD_THR_CO2      = 0,
    WD_THR_PM25     = 1,
    WD_THR_TEMP_HUM = 2,
    WD_THR_ACTUATOR = 3,
    WD_THR_COUNT    = 4
} wd_thread_id_t;

#define IAQ_MAX_WD_EVENTS 32U

typedef struct {
    uint64_t       detected_ns;
    wd_thread_id_t thread_id;
    uint32_t       missed_intervals;
} watchdog_event_t;

/* =========================================================================
 * Shared Process 1 Context (sensor_node: Gan + Tan + Lee)
 * ========================================================================= */
typedef struct {
    /* Global run control */
    volatile sig_atomic_t running;
    run_mode_t            run_mode;
    bool                  pin_core0;

    /* Shared IAQ buffer / latest state lock (PI contention target) */
    iaq_sync_lock_t       state_lock;

    /* Separate lightweight condvar mutex so actuator_ctrl_thr wakes cleanly
     * and then contends on state_lock (deterministic Scenario 1 PI). */
    pthread_mutex_t       wake_mutex;
    pthread_cond_t        wake_cond;
    bool                  anomaly_pending;
    uint32_t              pending_cycle_id;
    uint64_t              pending_t0_cycles;
    uint64_t              pending_t0_ns;

    /* Latest filtered environmental state (protected by state_lock) */
    iaq_packet_t          latest_state;

    /* Actuator outputs (updated by actuator_ctrl_thr / watchdog failsafe) */
    hvac_mode_t           hvac_mode;
    alarm_state_t         alarm_state;
    uint32_t              clear_streak;
    atomic_bool           failsafe_active;

    /* Deferred timing log buffer (written by actuator_ctrl_thr) */
    actuator_timing_record_t timing_records[IAQ_MAX_TIMING_RECORDS];
    uint32_t                 timing_count;
    uint32_t                 deadline_misses;
    uint64_t                 cycles_per_sec;

    /* Watchdog heartbeats & event log */
    atomic_uint_fast64_t  heartbeats[WD_THR_COUNT];
    atomic_bool           wd_monitor_mask[WD_THR_COUNT];
    watchdog_event_t      wd_events[IAQ_MAX_WD_EVENTS];
    uint32_t              wd_event_count;
    uint64_t              wd_stall_start_ns;

    /* Scenario 1 deterministic PI synchronization */
    sem_t                 sem_med_start;
    sem_t                 sem_cycle_done;
} sensor_node_ctx_t;

/* =========================================================================
 * Shared Helper APIs (implemented in actuator.c & watchdog.c)
 * ========================================================================= */
int  iaq_pin_to_core0(void);
uint64_t iaq_monotonic_ns(void);
int  iaq_sync_init(iaq_sync_lock_t *lock, sync_proto_t proto);
void iaq_sync_destroy(iaq_sync_lock_t *lock);
int  iaq_sync_lock(iaq_sync_lock_t *lock);
int  iaq_sync_unlock(iaq_sync_lock_t *lock);

int  sensor_node_ctx_init(sensor_node_ctx_t *ctx, run_mode_t mode, sync_proto_t proto);
void sensor_node_ctx_destroy(sensor_node_ctx_t *ctx);

/* Trigger actuator_ctrl_thr on anomaly (called by sensor thread / harness) */
void actuator_signal_anomaly(sensor_node_ctx_t *ctx, uint32_t cycle_id,
                             uint64_t t0_cycles, uint64_t t0_ns);

/* Thread entry points (Member 2: Tan) */
void *actuator_ctrl_thr(void *arg);
void *watchdog_thr(void *arg);

/* Deferred log flush helpers (call OUTSIDE hot path / on shutdown) */
int  actuator_write_csv(const sensor_node_ctx_t *ctx, const char *filepath);
void actuator_print_summary(const sensor_node_ctx_t *ctx, const char *label);
void watchdog_print_summary(const sensor_node_ctx_t *ctx);
const char *hvac_mode_str(hvac_mode_t mode);
const char *wd_thread_name(wd_thread_id_t id);

/* =========================================================================
 * Low-Priority Buffer Drain Module APIs (Member 4: Lee — local_drain.c)
 * ========================================================================= */
typedef struct {
    uint32_t ticks;
    uint32_t drained_packets;
    uint32_t ipc_ok_count;
    uint32_t ipc_crc_err_count;
    uint32_t ipc_auth_err_count;
    uint32_t ipc_replay_err_count;
    uint32_t broker_offline_drops;
} local_drain_stats_t;

typedef int (*iaq_rb_pop_fn_t)(sensor_node_ctx_t *ctx, iaq_packet_t *out_pkt);

void *local_drain_thr(void *arg);
void  local_drain_set_pop_fn(iaq_rb_pop_fn_t fn);
void  local_drain_arm_pi_trigger(bool enable, double hold_ms);
void  local_drain_wake_shutdown(void);
void  local_drain_get_stats(local_drain_stats_t *out_stats);
void  local_drain_print_summary(void);

#ifdef __cplusplus
}
#endif

#endif /* SENSOR_NODE_CTX_H */
