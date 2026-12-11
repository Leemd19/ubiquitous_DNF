#ifndef IAQ_RING_BUFFER_H
#define IAQ_RING_BUFFER_H

#include <stdint.h>

#include "iaq_protocol.h"
#include "sensor_node_ctx.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Bounded IAQ Ring Buffer (FR-SEN-05, VER-03, VER-04).
 * Uses canonical IAQ_RING_BUFFER_CAPACITY and iaq_sync_lock_t from origin/main.
 */
typedef struct {
    iaq_packet_t     slots[IAQ_RING_BUFFER_CAPACITY];
    uint32_t         head;
    uint32_t         tail;
    uint32_t         count;
    uint32_t         rb_overflow_count;
    iaq_sync_lock_t *lock;
} iaq_ring_buffer_t;

/* Initialize ring buffer state and bind shared lock pointer. */
void rb_init(iaq_ring_buffer_t *rb, iaq_sync_lock_t *lock);

/*
 * Compute producer-side CRC-32 (bytes 0..43) and push packet into ring buffer.
 * Overwrites oldest unread slot when full (incrementing rb_overflow_count).
 * When use_lock == 0 && inject_yield != 0, publishes payload + indices before
 * sched_yield() and writes crc32 afterward to expose Scenario 2 torn reads.
 */
void rb_push_with_crc(iaq_ring_buffer_t *rb, iaq_packet_t *pkt, int use_lock, int inject_yield);

/*
 * Pop oldest slot verbatim into *out_pkt without recomputing crc32.
 * Returns 1 if a packet was popped, 0 if the ring buffer is empty.
 */
int rb_pop_verbatim(iaq_ring_buffer_t *rb, iaq_packet_t *out_pkt, int use_lock);

#ifdef __cplusplus
}
#endif

#endif /* IAQ_RING_BUFFER_H */
