#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied when building bobi-mtl, BEFORE ./build.sh, after
# patch_tx_burst_rendezvous which writes the commit port-restart guard this patch anchors on).
#
# RE-JOIN THE MULTICAST GROUPS ONCE THE LINK IS BACK AFTER A TM HIERARCHY COMMIT.
#
# ── Why (dl-360-1, E810 100G DPDK, 2026-12-03) ─────────────────────────────────────────────────
# A new TX queue rate (a session created, or an output changing format) goes through
# rte_tm_hierarchy_commit, and the ice PMD stops and restarts the WHOLE port to commit
# (ice_tm.c, ice_hierarchy_commit). The physical link drops (libmtl logs tx_link_down_dropped).
# Every RX session on that port then received nothing for 15-18 s, until our engine's watchdog
# recreated the sessions (leave/join). Measured AFTER the switch ports were set to spanning-tree
# edge: 17.9 s on all four inputs, recovery exactly at the watchdog's 15 s threshold.
#
# The switch forgets the port's IGMP memberships when the link drops, and nobody tells it again:
# libmtl stops its own periodic reports as soon as it hears an external querier
# (mcast_membership_report_cb, `has_external_query`), so it waits for the next general query.
# libmtl already has the function for this case -- mt_mcast_restore() re-applies the multicast MAC
# filters and sends a membership report -- but nothing calls it.
#
# ── The fix ────────────────────────────────────────────────────────────────────────────────────
# After every commit, arm an EAL alarm that polls the link every 100 ms. Once the link has been
# seen DOWN then UP (or is still up after 2 s, if the drop was too short to be seen), call
# mt_mcast_restore(), then again 1, 2, 4 and 8 s later (the first report can leave while the link
# is up for the PMD but not yet passing traffic). Logged at warning level (the engine runs libmtl
# at warning). Gives up after 120 s with a warning; the engine's watchdog stays as the fallback. The alarm runs on the EAL interrupt thread, like libmtl's own IGMP report timer.

import sys

F = "lib/src/dev/mt_dev.c"
MARK = "/* bobi.studio: mcast restore after commit */"

c = open(F).read()
if MARK in c:
    print("patch mcast restore after commit: already applied"); sys.exit(0)

ANCHOR_FN = "static int dev_tx_queue_set_rl_rate("
ANCHOR_CALL = """  if (ret < 0) {
    err("%s(%d), commit error (%d)%s\\n", __func__, port, ret,
        mt_string_safe(error.message));
    return ret;
  }

  tx_queue->bps = bps;
"""
ANCHOR_INC = '#include "mt_dev.h"\n'
for name, needle in (("function", ANCHOR_FN), ("commit result", ANCHOR_CALL),
                     ("include", ANCHOR_INC), ("restart guard", "bobi.studio: commit port-restart guard")):
    if c.count(needle) != 1:
        print("patch mcast restore after commit: ERROR -- anchor '%s' found %d times" % (name, c.count(needle)))
        sys.exit(1)

HELPERS = MARK + """
/* Defined in mt_mcast.c, not declared in its header (nothing called it before this patch). */
int mt_mcast_restore(struct mtl_main_impl* impl, enum mtl_port port);

#define BOBI_MCAST_RESTORE_POLL_US (100 * 1000)
#define BOBI_MCAST_RESTORE_UP_GRACE (20)  /* polls: link never seen down -> restore after 2 s */
#define BOBI_MCAST_RESTORE_MAX (1200)     /* polls: give up after 120 s */
static int bobi_mcast_polls[RTE_MAX_ETHPORTS];
static int bobi_mcast_saw_down[RTE_MAX_ETHPORTS];
static int bobi_mcast_sent[RTE_MAX_ETHPORTS];     /* 0 = waiting for the link, k = k-th report */
#define BOBI_MCAST_RESTORE_REPEATS (4)     /* reports at 0, 1, 2, 4 and 8 s after the link is back */

static void bobi_mcast_restore_cb(void* arg) {
  struct mt_interface* inf = arg;
  uint16_t pid = inf->port_id;
  int n = ++bobi_mcast_polls[pid];
  if (bobi_mcast_sent[pid]) {
    /* Already restored once: repeat the report (1, 2, 4, 8 s later). The first one can leave
     * while the link is up for the PMD but not yet passing traffic; a spare report costs nothing. */
    mt_mcast_restore(inf->parent, inf->port);
    if (++bobi_mcast_sent[pid] <= BOBI_MCAST_RESTORE_REPEATS)
      rte_eal_alarm_set((uint64_t)BOBI_MCAST_RESTORE_POLL_US * 10 * (1u << (bobi_mcast_sent[pid] - 2)),
                        bobi_mcast_restore_cb, inf);
    return;
  }
  struct rte_eth_link link;
  memset(&link, 0, sizeof(link));
  int up = (rte_eth_link_get_nowait(pid, &link) == 0) && link.link_status;
  if (!up) bobi_mcast_saw_down[pid] = 1;
  if (up && (bobi_mcast_saw_down[pid] || n >= BOBI_MCAST_RESTORE_UP_GRACE)) {
    mt_mcast_restore(inf->parent, inf->port);
    warn("%s(%d), bobi: multicast filters and IGMP joins restored %d ms after commit (link %s), "
         "repeated 1, 2, 4 and 8 s later\\n", __func__, inf->port,
         n * (BOBI_MCAST_RESTORE_POLL_US / 1000),
         bobi_mcast_saw_down[pid] ? "came back" : "never seen down");
    bobi_mcast_sent[pid] = 1;
    rte_eal_alarm_set((uint64_t)BOBI_MCAST_RESTORE_POLL_US * 10, bobi_mcast_restore_cb, inf);
    return;
  }
  if (n >= BOBI_MCAST_RESTORE_MAX) {
    warn("%s(%d), bobi: link not back %d s after commit, multicast NOT restored (watchdog left)\\n",
         __func__, inf->port, n / 10);
    return;
  }
  rte_eal_alarm_set(BOBI_MCAST_RESTORE_POLL_US, bobi_mcast_restore_cb, inf);
}

/* A commit restarts the port: start (or restart) waiting for the link, then re-join. */
static void bobi_mcast_restore_after_commit(struct mt_interface* inf) {
  rte_eal_alarm_cancel(bobi_mcast_restore_cb, inf);
  bobi_mcast_polls[inf->port_id] = 0;
  bobi_mcast_saw_down[inf->port_id] = 0;
  bobi_mcast_sent[inf->port_id] = 0;
  rte_eal_alarm_set(BOBI_MCAST_RESTORE_POLL_US, bobi_mcast_restore_cb, inf);
}

"""

c = c.replace(ANCHOR_INC, ANCHOR_INC + "#include <rte_alarm.h> " + MARK + "\n", 1)
c = c.replace(ANCHOR_FN, HELPERS + ANCHOR_FN, 1)
c = c.replace(ANCHOR_CALL, "  bobi_mcast_restore_after_commit(inf); " + MARK + "\n" + ANCHOR_CALL, 1)

open(F, "w").write(c)
print("patch mcast restore after commit: OK (mt_mcast_restore once the link is back after each TM commit)")
