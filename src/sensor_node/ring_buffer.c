#include "ring_buffer.h"

#include <sched.h>
#include <stddef.h>
#include <string.h>

void rb_init(iaq_ring_buffer_t *rb, iaq_sync_lock_t *lock)
{
    if (rb == NULL) {
        return;
    }

    memset(rb, 0, sizeof(*rb));
    rb->lock = lock;
}

void rb_push_with_crc(iaq_ring_buffer_t *rb, iaq_packet_t *pkt, int use_lock, int inject_yield)
{
    if (rb == NULL || pkt == NULL) {
        return;
    }

    /* Producer-side IEEE 802.3 CRC-32 over bytes 0 .. offsetof(crc32)-1 (44 bytes) */
    pkt->crc32 = iaq_packet_crc32(pkt);

    if (use_lock != 0 && rb->lock != NULL) {
        (void)iaq_sync_lock(rb->lock);
    }

    uint32_t idx = rb->head;

    if (use_lock == 0 && inject_yield != 0) {
        /*
         * Scenario 2 (TC-03) Baseline torn-read window:
         * 1. Write payload bytes 0..43 while leaving stale crc32 in the slot.
         * 2. Advance head/count (overwrite-oldest if full) so reader can pop now.
         * 3. Compiler barrier + sched_yield() to expose torn (new payload, stale crc32).
         * 4. Complete write by storing real crc32.
         */
        memcpy(&rb->slots[idx], pkt, offsetof(iaq_packet_t, crc32));

        rb->head = (idx + 1U) % IAQ_RING_BUFFER_CAPACITY;
        if (rb->count == IAQ_RING_BUFFER_CAPACITY) {
            rb->tail = (rb->tail + 1U) % IAQ_RING_BUFFER_CAPACITY;
            rb->rb_overflow_count++;
        } else {
            rb->count++;
        }

        __asm__ __volatile__("" ::: "memory");
        (void)sched_yield();

        rb->slots[idx].crc32 = pkt->crc32;
    } else {
        memcpy(&rb->slots[idx], pkt, sizeof(iaq_packet_t));

        rb->head = (idx + 1U) % IAQ_RING_BUFFER_CAPACITY;
        if (rb->count == IAQ_RING_BUFFER_CAPACITY) {
            rb->tail = (rb->tail + 1U) % IAQ_RING_BUFFER_CAPACITY;
            rb->rb_overflow_count++;
        } else {
            rb->count++;
        }
    }

    if (use_lock != 0 && rb->lock != NULL) {
        (void)iaq_sync_unlock(rb->lock);
    }
}

int rb_pop_verbatim(iaq_ring_buffer_t *rb, iaq_packet_t *out_pkt, int use_lock)
{
    if (rb == NULL || out_pkt == NULL) {
        return 0;
    }

    if (use_lock != 0 && rb->lock != NULL) {
        (void)iaq_sync_lock(rb->lock);
    }

    if (rb->count == 0U) {
        if (use_lock != 0 && rb->lock != NULL) {
            (void)iaq_sync_unlock(rb->lock);
        }
        return 0;
    }

    /* Copy slot verbatim — MUST NOT recompute crc32 (VER-03 / VER-04) */
    memcpy(out_pkt, &rb->slots[rb->tail], sizeof(iaq_packet_t));
    rb->tail = (rb->tail + 1U) % IAQ_RING_BUFFER_CAPACITY;
    rb->count--;

    if (use_lock != 0 && rb->lock != NULL) {
        (void)iaq_sync_unlock(rb->lock);
    }

    return 1;
}
