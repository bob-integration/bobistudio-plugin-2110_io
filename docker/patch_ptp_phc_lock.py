#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied when building bobi-mtl, BEFORE ./build.sh).
#
# ONE PROCESS-WIDE LOCK AROUND EVERY PHC ACCESS, AND A WITNESS OF THE PHC TIMER SKEW.
#
# ── Why (dl-360-1, E810 100G DPDK, 2026-12-04) ─────────────────────────────────────────────────
# The engine said "locked, -6 ns" while its outputs were 76.4 ms late, RTP stamps AND emission grid
# (measured by a ConnectX-7 receiver in hardware PTP), and CLOCK_REALTIME +76.6 ms off TAI (measured
# against the controller's NTP). The servo locks the timestamps of the PTP packets, which the E810
# latches in its PHY timers; sessions and phc2sys read the main timer (GLTSYN_TIME). The two had
# drifted 76 ms apart, and nothing in libmtl could see it.
#
# How they drift apart: ptp_timesync_lock()/unlock() are empty upstream ("todo"), and the DPDK ice
# PMD takes no PTP semaphore either. ice_ptp_adj_clock() and ice_ptp_write_incval_locked() each
# stage a command for the PHY timers AND the main timer, then fire both with one sync command. Two
# writers run concurrently in this process: the PTP processing of each port (one E810 timer shared
# by both ports) and the EAL alarm thread (ptp_monitor_handler -> ptp_adjust_delta, sync timeouts).
# A command staged by one and fired by the other reaches one timer and not the other. In the log,
# the offsets line up with that: a phc2sys re-step of -6.7 ms next to "sync timeout", then a servo
# re-jump of exactly 70 x 2^32 ns, which is the 32-bit RX stamp extended against a main timer that
# no longer matches the PHY timer (ice_tstamp_convert_32b_64b).
#
# ── The fix ────────────────────────────────────────────────────────────────────────────────────
# 1. ptp_timesync_lock()/unlock() take ONE pthread mutex for the whole process (not per port: the
#    E810 timer is per device), with priority inheritance. Only the WRITERS take it (adjust_time,
#    adjust_freq, and phc2sys's sampling loop); the reads are released from it, see UNLOCKED_READS.
# 2. Witness: on each Sync, the PHC is read right after the RX stamp of that Sync. The difference is
#    the processing delay (microseconds) plus the skew between the main timer and the PHY timers.
#    mt_bobi_ptp_phc_skew() returns the last one; mtl_rx publishes it as ptp.phc_skew_ns on :8080.
#    On 2026-12-04 it would have read 76 ms.

import sys

F = "lib/src/mt_ptp.c"
FH = "lib/src/mt_main.h"
MARK = "/* bobi.studio: process-wide PHC lock */"

c = open(F).read()
if MARK in c:
    print("patch ptp phc lock: already applied"); sys.exit(0)

OLD_LOCK = """static inline void ptp_timesync_lock(struct mt_ptp_impl* ptp) { /* todo */
  MTL_MAY_UNUSED(ptp);
}

static inline void ptp_timesync_unlock(struct mt_ptp_impl* ptp) { /* todo */
  MTL_MAY_UNUSED(ptp);
}
"""
NEW_LOCK = MARK + """
static pthread_mutex_t bobi_phc_mutex;
static pthread_once_t bobi_phc_mutex_once = PTHREAD_ONCE_INIT;

static void bobi_phc_mutex_init(void) {
  pthread_mutexattr_t a;
  pthread_mutexattr_init(&a);
  /* Callers include SCHED_FIFO threads: a holder preempted on a shared core must be boosted. */
  pthread_mutexattr_setprotocol(&a, PTHREAD_PRIO_INHERIT);
  pthread_mutex_init(&bobi_phc_mutex, &a);
  pthread_mutexattr_destroy(&a);
}

static inline void ptp_timesync_lock(struct mt_ptp_impl* ptp) {
  MTL_MAY_UNUSED(ptp);
  pthread_once(&bobi_phc_mutex_once, bobi_phc_mutex_init);
  pthread_mutex_lock(&bobi_phc_mutex);
}

static inline void ptp_timesync_unlock(struct mt_ptp_impl* ptp) {
  MTL_MAY_UNUSED(ptp);
  pthread_mutex_unlock(&bobi_phc_mutex);
}
"""

OLD_SYNC = """  ptp_timesync_read_rx_time(ptp, timesync, &rx_ns);
#if MT_PTP_CHECK_HW_SW_DELTA"""
NEW_SYNC = """  /* bobi.studio: PHC timer skew witness (patch_ptp_phc_lock): PHC now minus this Sync's RX stamp */
  if (!ptp_timesync_read_rx_time(ptp, timesync, &rx_ns) && rx_ns && !ptp->no_timesync) {
    uint64_t bobi_now = ptp_timesync_read_time(ptp);
    if (bobi_now) {
      ptp->bobi_phc_skew = (int64_t)(bobi_now - rx_ns);
      ptp->bobi_has_phc_skew = true;
    }
  }
#if MT_PTP_CHECK_HW_SW_DELTA"""

# READS stay outside the lock. They stage no command (GLTSYN_TIME and the latched timestamps are
# plain register reads), and TX sessions read the PHC on every frame (mt_get_ptp_time ->
# ptp_from_eth): behind the lock they waited for each E810 adjust (sideband messages to the PHY),
# about once a second. Measured on 2026-12-04 with the first version that locked them too: a frame
# sent ~1 period late every ~1 s on 239.4.1.6, then caught up at -0.8 ms per frame.
UNLOCKED_READS = (
    ("read time", "  ptp_timesync_lock(ptp);\n  ret = rte_eth_timesync_read_time(port_id, &spec);\n"
                  "  ptp_timesync_unlock(ptp);\n",
     "  ret = rte_eth_timesync_read_time(port_id, &spec); /* bobi.studio: read, no lock */\n"),
    ("read tx stamp", "  ptp_timesync_lock(ptp);\n  ret = rte_eth_timesync_read_tx_timestamp(port_id, &spec);\n"
                      "  ptp_timesync_unlock(ptp);\n",
     "  ret = rte_eth_timesync_read_tx_timestamp(port_id, &spec); /* bobi.studio: read, no lock */\n"),
    ("read rx stamp", "  ptp_timesync_lock(ptp);\n  ret = rte_eth_timesync_read_rx_timestamp(port_id, &spec, flags);\n"
                      "  ptp_timesync_unlock(ptp);\n",
     "  ret = rte_eth_timesync_read_rx_timestamp(port_id, &spec, flags); /* bobi.studio: read, no lock */\n"),
)

for name, old in (("lock stubs", OLD_LOCK), ("sync rx time", OLD_SYNC)) + tuple((n, o) for n, o, _ in UNLOCKED_READS):
    if c.count(old) != 1:
        print("patch ptp phc lock: ERROR -- %s not found as expected (%d)" % (name, c.count(old)))
        sys.exit(1)
c = c.replace(OLD_LOCK, NEW_LOCK, 1).replace(OLD_SYNC, NEW_SYNC, 1)
for _name, old, new in UNLOCKED_READS:
    c = c.replace(old, new, 1)
if "#include <pthread.h>" not in c:
    c = c.replace('#include "mt_ptp.h"\n', '#include "mt_ptp.h"\n\n#include <pthread.h>\n', 1)

c += """
/* bobi.studio (patch_ptp_phc_lock): PHC read right after a Sync minus that Sync's RX stamp, ns.
 * Processing delay plus main-timer vs PHY-timer skew; false before the first Sync. */
bool mt_bobi_ptp_phc_skew(struct mtl_main_impl* impl, enum mtl_port port, int64_t* out_ns) {
  struct mt_ptp_impl* ptp = mt_get_ptp(impl, port);
  if (!ptp || !ptp->active || !ptp->bobi_has_phc_skew) return false;
  if (out_ns) *out_ns = ptp->bobi_phc_skew;
  return true;
}
"""

h = open(FH).read()
ANCHOR = "  int64_t bobi_last_delta;"
if h.count(ANCHOR) != 1:
    print("patch ptp phc lock: ERROR -- struct anchor bobi_last_delta not found (%d)" % h.count(ANCHOR))
    sys.exit(1)
h = h.replace(ANCHOR,
              "  int64_t bobi_phc_skew;       /* bobi.studio: PHC now - Sync RX stamp, ns (patch_ptp_phc_lock) */\n"
              "  bool bobi_has_phc_skew;\n" + ANCHOR, 1)

open(F, "w").write(c)
open(FH, "w").write(h)
print("patch ptp phc lock: OK (one PHC mutex per process, phc skew witness)")
