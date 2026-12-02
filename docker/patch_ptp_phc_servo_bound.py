#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied at the bobi-mtl build, BEFORE ./build.sh, AFTER
# patch_ptp_adjust_freq and patch_phc2sys_servo_bound).
#
# BOUNDS THE PHC SERVO (PHC <- grandmaster) AND MAKES ITS ANTI-ABERRATION BARRIER WORK.
# The sibling phc2sys servo (CLOCK_REALTIME <- PHC) was bounded on 2026-10-17; that patch left this
# one alone on the grounds that "the card accepts large corrections". It does — DPDK 26.03's
# `ice_timesync_adjust_freq` only guards against overflow — and that is precisely why nothing stops
# this integrator once it is fed a bad sample.
#
# ── What was measured (node 34 / dl360-1, E810-C-Q2, 2022-7 pair, 2026-11-09 → 2026-11-11) ──────
# |offset| > 1 us 41 % of the time over 24 h, excursions to -726,9 s then -1085,7 s. One episode
# captured port by port (libmtl stats every 10 s, MTL_LOG_LEVEL=info), 2026-11-11 13:00 UTC:
#   1. chaos, 2 min 30: both ports leave in the SAME 10 s window, but the red port (the one this
#      servo drives) at +/-25 ms from the first window, the blue one at +/-0,1 ms — a common cause
#      would hit both alike; a 5-10x gap means a loop amplifies on red;
#   2. escalation, ~20 s: 54 ms -> 512 ms -> -1,5 s -> -576 s;
#   3. ~75 s of "not connected", then a full reset and a clean re-acquisition.
# In healthy state the barrier rejects 70-80 % of red's samples and 40-50 % of blue's.
# A first attempt (patch_ptp_single_servo.py, refuted, not wired) silenced blue: red alone ran the
# PHC at ~87x nominal speed and dragged CLOCK_REALTIME more than a day ahead in 20 min.
#
# ── The three defects, read in the exact compiled mt_ptp.c (pinned SHA + all our patches) ──────
#  1. UNBOUNDED INTEGRATOR. `pi_sample`, LOCKED forever: drift += 0,7*offset; ppb = 0,3*offset +
#     drift — offset in ns, ppb out, no clamp, no anti-windup, never back to JUMP. A single 25 ms
#     sample adds 17,5e6 ppb (1,75 %) to the integrator. That is the escalation of phase 2, and the
#     87x of the refuted attempt.
#  2. BARRIER WINDOW SCALED ON CLOCK QUALITY. expect_delta = |expect_result_avg| * (2..5). With a
#     good clock the average is a few ns: red at 7 ns gets a 14-35 ns window for a +/-100 ns jitter.
#     The 100 us floor upstream wrote exists only in the branch where the average is ZERO.
#  3. REJECTION IS A NO-OP ON THE phc2sys PORT. `#ifdef MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ /
#     if (!ptp->phc2sys_active) return -EIO;` — on the port that runs phc2sys a rejected sample
#     falls through, resets the error counter and is APPLIED. That macro is defined nowhere
#     upstream: patch_ptp_adjust_freq (ours, 2026-08-30) is what brought this branch to life.
#
# ── What this patch changes, and nothing else ──────────────────────────────────────────────────
#  A. FREQUENCY BOUND + ANTI-WINDUP: the LOCKED demand is clamped to +/-500 ppm (the same envelope
#     as the phc2sys patch; 70x the 7 ppm rate error measured on this oscillator on 2026-08-30),
#     and a clamped cycle is not integrated (drift restored to its value before pi_sample).
#  B. RE-ACQUIRE OVER 1 ms: a locked servo receiving |offset| > 1 ms is reset to nominal rate and
#     re-acquires (2 samples, drift estimate, JUMP, LOCK) instead of integrating it. The JUMP then
#     uses a LATER sample — a one-off aberration only costs a reset, not a step to a wrong value.
#     1 ms is the threshold the phc2sys patch already uses, for the same reasons (~3000x a healthy
#     offset; beyond it the linear correction leaves any sane rate envelope).
#  C. BARRIER: 100 us floor in every case (upstream's own constant), and a rejected sample is
#     rejected on every port. Healthy +/-100 ns jitter is no longer "aberrant"; a millisecond one is.
#
# NOT changed, deliberately: two instances still run on one shared PHC (the single-writer question
# stays open), and two upstream slips are left for an upstream Issue — `expect_result_sum += delta`
# twice (the average is doubled) and `expect_t2_t1_delta_avg = 0` twice in ptp_result_reset (the
# t4_t3 one is never reset). Changing one class of thing at a time is how this one gets measured.
#
# ⚠ CHANGES CLOCK BEHAVIOUR. Deploy only under an automatic rollback guard, and judge it against
# the 24 h reference (41,0 % beyond 1 us), not against one hour.

import sys

F = "lib/src/mt_ptp.c"
MARK = "bobi.studio: PHC servo bound"

c = open(F).read()
if MARK in c:
    print("patch PTP PHC servo bound: already applied"); sys.exit(0)


def unique(text, anchor, what):
    n = text.count(anchor)
    if n != 1:
        print("patch PTP PHC servo bound: ERROR — anchor for %s found %d times, expected 1 "
              "(upstream or patch-order shape changed: DO NOT force)" % (what, n))
        sys.exit(1)


# ── A + B : helpers, inserted right before ptp_adjust_delta (after the macro and the helpers it
#    needs, ptp_timesync_adjust_freq / _time, are defined) ─────────────────────────────────────
SIG = "static void ptp_adjust_delta(struct mt_ptp_impl* ptp, int64_t delta, bool error_correct) {"
unique(c, SIG, "ptp_adjust_delta signature")
if "#define MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ" not in c or c.index(
        "#define MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ") > c.index(SIG):
    print("patch PTP PHC servo bound: ERROR — patch_ptp_adjust_freq must be applied first")
    sys.exit(1)

HELPERS = r'''/* bobi.studio: PHC servo bound — cf. plugins/2110_io/docker/patch_ptp_phc_servo_bound.py.
 * libmtl's PI servo for the PHC has no frequency limit, no anti-windup and never re-jumps once
 * locked: one bad sample winds the integrator up (measured: an escalation to -576 s, and a PHC run
 * at ~87x nominal speed). Same remedy as the phc2sys servo got on 2026-10-17. */
#define BOBI_PHC_PPB_MAX 500000.0  /* +/-500 ppm, 70x the 7 ppm measured on this oscillator */
#define BOBI_PHC_REJUMP_NS 1000000 /* 1 ms: beyond it, re-acquire instead of integrating */

static double bobi_phc_ppb_bound(struct mt_ptp_impl* ptp, double ppb, double drift_before) {
  static uint64_t last_ns, quiet;
  if (ppb <= BOBI_PHC_PPB_MAX && ppb >= -BOBI_PHC_PPB_MAX) return ppb;
  ptp->servo.drift = drift_before; /* anti-windup: never integrate an unapplied demand */
  uint64_t now = mt_get_monotonic_time();
  if (now - last_ns > 10ULL * NS_PER_S) {
    warn("%s(%d), PHC servo demand %.0f ppb clamped to +/-%.0f, integrator held (%" PRIu64
         " more since last report)\n",
         __func__, ptp->port, ppb, BOBI_PHC_PPB_MAX, quiet);
    last_ns = now;
    quiet = 0;
  } else {
    quiet++;
  }
  return ppb > 0 ? BOBI_PHC_PPB_MAX : -BOBI_PHC_PPB_MAX;
}

static bool bobi_phc_servo_rejump(struct mt_ptp_impl* ptp, int64_t delta) {
  static uint64_t last_ns, quiet;
  if (ptp->servo.count < 4) return false; /* only a LOCKED servo re-acquires */
  if (labs(delta) <= BOBI_PHC_REJUMP_NS) return false;
  memset(&ptp->servo, 0, sizeof(ptp->servo)); /* 2 samples, drift, JUMP, LOCK — as at start */
  ptp_timesync_adjust_freq(ptp, 0, 0);       /* back to nominal rate meanwhile */
  uint64_t now = mt_get_monotonic_time();
  if (now - last_ns > 10ULL * NS_PER_S) {
    warn("%s(%d), PHC servo offset %" PRId64 " ns beyond %d ns, re-acquiring (%" PRIu64
         " more since last report)\n",
         __func__, ptp->port, delta, BOBI_PHC_REJUMP_NS, quiet);
    last_ns = now;
    quiet = 0;
  } else {
    quiet++;
  }
  return true;
}

'''
c = c.replace(SIG, HELPERS + SIG, 1)

# ── A + B : the servo call inside ptp_adjust_delta ──────────────────────────────────────────────
CALL = "      ppb = pi_sample(&ptp->servo, -1 * delta, ptp->t2, &state);\n"
unique(c, CALL, "pi_sample call of the PHC servo")
NEW_CALL = (
    "      /* bobi.studio: PHC servo bound — re-acquire over 1 ms, clamp + anti-windup otherwise */\n"
    "      if (bobi_phc_servo_rejump(ptp, delta)) {\n"
    "        ppb = 0.0;\n"
    "        state = UNLOCKED;\n"
    "      } else {\n"
    "        double bobi_drift_before = ptp->servo.drift;\n"
    "        ppb = pi_sample(&ptp->servo, -1 * delta, ptp->t2, &state);\n"
    "        if (state == LOCKED) ppb = bobi_phc_ppb_bound(ptp, ppb, bobi_drift_before);\n"
    "      }\n")
c = c.replace(CALL, NEW_CALL, 1)

# ── C : barrier floor in every case ────────────────────────────────────────────────────────────
FLOOR = ("    if (!expect_delta) {\n"
         "      expect_delta = ptp->delta_result_sum / ptp->delta_result_cnt * 2;\n"
         "      expect_delta = RTE_MAX(expect_delta, 100 * 1000); /* min 100us */\n"
         "    }\n")
unique(c, FLOOR, "barrier window")
c = c.replace(FLOOR, FLOOR +
    "    /* bobi.studio: PHC servo bound — the window scales on |average|, so a good clock (a few ns)\n"
    "     * made healthy +/-100 ns jitter \"aberrant\": 70-80 %% of samples rejected, measured. Apply\n"
    "     * upstream's own 100 us floor in every case, not only when the average is zero. */\n"
    "    expect_delta = RTE_MAX(expect_delta, 100 * 1000);\n".replace("%%", "%"), 1)

# ── C : a rejected sample is rejected on every port ────────────────────────────────────────────
REJ = ("#ifdef MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ\n"
       "      if (!ptp->phc2sys_active) return -EIO;\n"
       "#else\n"
       "      return -EIO;\n"
       "#endif\n")
unique(c, REJ, "rejection return")
c = c.replace(REJ,
    "      /* bobi.studio: PHC servo bound — upstream let a REJECTED sample through on the phc2sys\n"
    "       * port (dead code until our adjust_freq patch defined the macro): it reset the error\n"
    "       * counter and fed the unbounded PI with exactly the sample the barrier had refused. */\n"
    "      return -EIO;\n", 1)

open(F, "w").write(c)
print("patch PTP PHC servo bound: applied (clamp +/-500 ppm + anti-windup, re-acquire > 1 ms, "
      "barrier 100 us floor, rejection effective on every port)")
