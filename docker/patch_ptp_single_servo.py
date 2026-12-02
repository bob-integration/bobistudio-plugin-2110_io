#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied at the bobi-mtl build, BEFORE ./build.sh).
#
# ⛔ NOT WIRED IN, AND MUST NOT BE — TRIED AND REFUTED AS A STANDALONE FIX (2026-11-11).
# Built as bobi-mtl:0.108.3 and run on dl360-1 for 20 min. It made things far WORSE, measured:
# |offset| median 43 259 s over 12 min (100 % of samples beyond 1 us, against 41 % before), path
# delay median 444 ms (against 154 ns), and the PHC took an uncorrected step that phc2sys then
# faithfully followed — it dragged the node's CLOCK_REALTIME to 2026-11-12 16:23, over a day
# ahead. Reverted to 0.108.1; the clock came back to -589 ns within one PTP re-acquisition.
#
# WHAT THAT PROVED, and it is the useful part: the second instance was not only fighting, it was
# also CORRECTING. Silencing it removed an accidental mutual correction that had been masking the
# real defect — the anti-aberration barrier that disarms after 11 rejects and lets an UNCLIPPED
# step reach the clock (found 2026-10-26, -726,9 s then -1085,7 s measured in the field; here it
# reached +28,5 h once nothing pulled back). The diagnosis below stands and is verified in the
# source; the REMEDY ORDER was wrong.
#
# Do not re-enable this before the jump amplitude is bounded. Bound the step first, confirm the
# clock holds, and only then reconsider reserving the servo to one port.
#
# ONLY ONE PTP INSTANCE MAY DRIVE THE CLOCK — on a 2022-7 pair both legs are two PCI functions of
# ONE NIC, and they share ONE hardware clock. Today both servo it, against each other.
#
# ── What was measured (node 34 / dl360-1, E810-C-Q2, 2026-11-09 → 2026-11-11) ──────────────────
# |offset| > 1 us: 49,2 % then 49,6 % of the time, 136 episodes in 25,1 h (median 147 s, max
# 3056 s). Extremes: offset -726,889 s then -1085,672 s, path delay 59,953 s. OUTSIDE an episode
# the same clock is irreproachable: |offset| median 25 ns, path delay 154 ns — four orders of
# magnitude apart, so this is not drift, wiring or hardware wear. It is a bistable fight.
#
# Both legs inflate SYMMETRICALLY, which rules out a one-sided queueing problem and points at the
# time base both are computed from. Refuted on the way, each by measurement, so nobody re-runs
# them: CPU contention (the engine owns cores 0-15 alone, nothing else is scheduled there), RDMA
# churn (hourly correlation r = -0,23), and PTP sync timeouts (24 lines in 6 h, and the clock was
# at 0,0 % degraded during the very minutes they covered).
#
# ── The mechanism, read in the source ──────────────────────────────────────────────────────────
#  · mt_ptp.c `mt_ptp_init` loops over num_port and calls `ptp_init` for EVERY port, the secondary
#    one included as soon as it has offload timestamping (true of the E810). Only two behaviours
#    are reserved to the primary port: `ptp_sync_notify` and `phc2sys_init`. The full protocol AND
#    the clock adjustment run on both ports independently.
#  · DPDK's ice PMD `ice_timesync_adjust_time` / `ice_timesync_adjust_freq` write GLTSYN_* — DEVICE
#    registers — selected by `hw->func_caps.ts_func_info.tmr_index_assoc`, with NO ownership check.
#    `ice_timesync_enable` IS gated on `src_tmr_owned`; the two adjust paths are not. Both PFs of a
#    2-port E810 are associated with the same source timer, so both reach the same clock.
#  · `ptp_timesync_lock()` / `ptp_timesync_unlock()`, which would have serialised that access, are
#    empty `/* todo */` stubs (mt_ptp.c:62-68) called from 7 sites. And they take the ptp INSTANCE
#    as argument, so even implemented they would be per-instance — never a cross-port guard.
#
# Two integrating PI servos on one shared rate register is a textbook dual-servo instability: each
# reads the other's correction as its own error and winds up. It predicts every observation — the
# aperiodicity (beat of two loops, intervals measured 0,7 to 102 min), the arbitrary amplitude
# (integrator windup, hence the 1085 s), the symmetry (one clock feeds both legs' offset AND path
# delay), and the excellence between fights (the loops transiently agree).
#
# ⚠ This aggravated when WE enabled the frequency servo (patch_ptp_adjust_freq, 2026-08-30).
# Before it, both instances only did bounded phase jumps; after, both run integrating loops on one
# shared rate register. That patch is right and stays — it is this missing gate that was wrong.
#
# ── What this patch does, and why it is safe ───────────────────────────────────────────────────
# The two hardware-writing helpers become no-ops on any port but MTL_PORT_P. Everything else is
# untouched: the secondary instance keeps receiving Sync/Follow_Up/Delay_Resp, keeps its statistics
# and keeps its software `coefficient`.
#
# It does NOT drop the instance. `mt_get_ptp` returns `impl->ptp[port]` with no NULL check and its
# callers dereference it immediately (mt_ptp.h:118-126, mt_ptp.c:402) — removing the instance would
# segfault the engine on the first timestamp asked on that port.
#
# The secondary port still reads a CORRECT time: `ptp_get_raw_time` reads GLTSYN_TIME_*(tmr_idx) —
# the same shared timer the primary instance servoes — and `ptp_correct_ts` then applies only a
# software residual, which converges to ~1.0 once the hardware is right.
#
# Returning 0 (success) is deliberate: the caller must believe the correction landed, because it
# DID — by the other instance, on the clock they share.
#
# Gating on MTL_PORT_P follows libmtl's own existing convention for exactly this kind of
# device-wide singleton (`phc2sys_init`, mt_ptp.c:1304). The hardware's own model is ownership
# (`src_tmr_owned`), which DPDK does not expose to the PMD user; the primary port is the faithful
# proxy for it.
#
# ⚠ THIS CHANGES CLOCK BEHAVIOUR, not a metric. To validate: at least 1 h of `ptp_stats.json` on
# the node, comparing the share of time |offset| > 1 us against the 49,6 % measured before.

import sys

F = "lib/src/mt_ptp.c"
MARK = "bobi.studio: only the source-timer owner servoes"

c = open(F).read()
if MARK in c:
    print("patch PTP single servo: already applied"); sys.exit(0)

# Anchors kept minimal and shape-identical in both helpers. patch_ptp_adjust_freq does NOT touch
# these lines (it only adds the #ifdef macro, a header field and a stat line), so the apply order
# between the two is free. Checked 2026-11-11 against MTL_REF 32b1b4e9.
ANCRES = (
    ("adjust_time",
     "  ptp_timesync_lock(ptp);\n"
     "  ret = rte_eth_timesync_adjust_time(ptp->port_id, delta);"),
    ("adjust_freq",
     "  ptp_timesync_lock(ptp);\n"
     "  ret = rte_eth_timesync_adjust_freq(ptp->port_id, ppm);"),
)

GARDE = (
    "  /* bobi.studio: only the source-timer owner servoes the clock. On a 2022-7 pair both legs\n"
    "   * are two PCI functions of ONE NIC sharing ONE source timer (GLTSYN_*, selected by\n"
    "   * tmr_index_assoc), and neither libmtl nor DPDK's ice PMD gates the adjust paths on\n"
    "   * ownership. Two servos then fight over one rate register. Measured on an E810-C-Q2:\n"
    "   * 49,6 % of the time beyond 1 us, excursions to 1085 s, while a single servo holds 25 ns.\n"
    "   * Same convention as phc2sys_init just below: the device-wide singleton lives on PORT_P. */\n"
    "  if (ptp->port != MTL_PORT_P) return 0;\n\n"
)

for nom, ancre in ANCRES:
    if ancre not in c:
        print("patch PTP single servo: ERROR — anchor for %s not found "
              "(upstream shape changed: DO NOT force)" % nom)
        sys.exit(1)
    if c.count(ancre) != 1:
        print("patch PTP single servo: ERROR — anchor for %s found %d times, expected 1"
              % (nom, c.count(ancre)))
        sys.exit(1)
    c = c.replace(ancre, GARDE + ancre)

if "MTL_PORT_P" not in c:
    print("patch PTP single servo: ERROR — MTL_PORT_P absent from the translation unit")
    sys.exit(1)

open(F, "w").write(c)
print("patch PTP single servo: applied (hardware clock adjusted from MTL_PORT_P only)")
