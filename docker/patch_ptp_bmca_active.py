#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied at the bobi-mtl build, BEFORE ./build.sh, AFTER
# patch_ptp_bmca_shadow).
#
# BMCA ACTIVE — each port follows its best qualified master, and ONE port of the pair, the SLAVE,
# alone writes the shared hardware clock. Steps 3 and 4 of docs/chantiers/BMCA_LIBMTL.md.
#
# ── Step 3: the master of each port ───────────────────────────────────────────────────────────
# Upstream adopts the FIRST Announce heard and keeps it until the daemon restarts. Here, on each
# port, the master is the best QUALIFIED entry of its foreign-master table (Erbest, computed by the
# shadow patch): adopted on its next Announce, dropped as soon as it expires or is beaten. A port
# with no qualified master follows nobody, so a silent master is never "followed" by inertia.
# Adoption reuses upstream's own init block (ptp_parse_announce), so the Delay_Req template, the
# master address and the time function are set exactly as before.
#
# ── Step 4: one writer ────────────────────────────────────────────────────────────────────────
# The two PCI functions of the E810 share ONE source timer, and both instances used to write it:
# port P with a PI frequency servo + phc2sys, the other with a phase step per sample. Now only the
# SLAVE port (Ebest, and only while its own master IS the Ebest parent) writes; the other port is
# PASSIVE: it measures and publishes its offset, never writes.
# The writer role MOVES with the SLAVE port, and with it the servo state: the frequency servo's
# drift and the whole phc2sys state are handed over, so the new writer starts from the rate the
# clock is running at, not from nominal (a ~7 ppm jump otherwise). The new writer re-acquires
# from 2 samples like a servo at start; the clock keeps its last frequency meanwhile.
# This is the configuration refuted ALONE on 2026-11-11 (0.108.3, patch_ptp_single_servo): it was
# refuted because the step amplitude was unbounded then. patch_ptp_phc_servo_bound (0.108.4)
# bounds it, and this patch requires it (anchor below).
#
# No qualified master anywhere: nobody writes, the clock holds its last frequency (holdover).
#
# ── Switch ────────────────────────────────────────────────────────────────────────────────────
# PTP_BMCA=active (environment, set by the orchestrator from the `ptp_bmca` setting) turns steps 3
# and 4 on. Anything else, or unset: upstream behaviour, the shadow still computed and published.
# Off by default so that one image carries both, and the switch is a restart, not a rebuild: the
# shadow must run 24 h on the field before the clock is handed to the BMCA.
#
# All role decisions and every hardware write of ptp_adjust_delta are taken under the shadow's
# mutex: the ports may be parsed from different threads, and a handover must not interleave with
# the previous writer's last write.

import sys

F = "lib/src/mt_ptp.c"
MARK = "bobi.studio: BMCA active"

c = open(F).read()
if MARK in c:
    print("patch PTP BMCA active: already applied"); sys.exit(0)


def unique(text, anchor, what):
    n = text.count(anchor)
    if n != 1:
        print("patch PTP BMCA active: ERROR — anchor for %s found %d times, expected 1 "
              "(upstream or patch-order shape changed: DO NOT force)" % (what, n))
        sys.exit(1)


unique(c, "static bool bobi_phc_servo_rejump(", "servo bound (patch_ptp_phc_servo_bound must run first)")
unique(c, "static void bobi_bmca_observe(", "BMCA shadow (patch_ptp_bmca_shadow must run first)")

# ── 1. forward declarations before ptp_adjust_delta ───────────────────────────────────────────
ADJ = "static void ptp_adjust_delta(struct mt_ptp_impl* ptp, int64_t delta, bool error_correct) {"
unique(c, ADJ, "ptp_adjust_delta")
c = c.replace(ADJ,
              "/* bobi.studio: BMCA active — defined with the BMCA block, before mt_ptp_parse */\n"
              "static int bobi_ptp_role_begin(struct mt_ptp_impl* ptp);\n"
              "static void bobi_ptp_role_end(int role);\n\n" + ADJ, 1)

# ── 2. the writer gate inside ptp_adjust_delta (frequency-servo build only) ───────────────────
HEAD = ("#ifdef MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ\n"
        "  double ppb;\n"
        "  enum servo_state state = UNLOCKED;\n"
        "\n"
        "  if (ptp->phc2sys_active) {\n"
        "    if (!error_correct) {\n")
unique(c, HEAD, "frequency branch of ptp_adjust_delta")
c = c.replace(HEAD,
              "#ifdef MTL_HAS_DPDK_TIMESYNC_ADJUST_FREQ\n"
              "  double ppb;\n"
              "  enum servo_state state = UNLOCKED;\n"
              "\n"
              "  /* bobi.studio: BMCA active — -1 upstream behaviour, 0 PASSIVE, 1 the writer */\n"
              "  int bobi_role = bobi_ptp_role_begin(ptp);\n"
              "  if (bobi_role == 0) {\n"
              "    /* PASSIVE: measured and published below; the clock is the SLAVE port's alone */\n"
              "  } else if (ptp->phc2sys_active) {\n"
              "    if (!error_correct) {\n", 1)
TAIL = ("  } else {\n"
        "    if (!ptp_timesync_adjust_time(ptp, delta))\n"
        "      dbg(\"%s(%d), master offset: %\" PRId64 \" path delay: %\" PRId64 \" adjust time.\\n\",\n"
        "          __func__, ptp->port_id, delta, ptp->path_delay);\n"
        "    else\n"
        "      err(\"%s(%d), PHC time adjust failed.\\n\", __func__, ptp->port_id);\n"
        "  }\n"
        "#else\n")
unique(c, TAIL, "stepper branch of ptp_adjust_delta")
c = c.replace(TAIL, TAIL.replace("  }\n#else\n", "  }\n  bobi_ptp_role_end(bobi_role);\n#else\n"), 1)

# ── 3. roles and master selection, inside the shadow block, before its JSON getter (which
#       publishes the mode and the writer) ───────────────────────────────────────────────────
SIG = "/* The shadow choice as a JSON object, for mtl_rx"
unique(c, SIG, "JSON getter of the BMCA shadow")
BODY = r'''/* bobi.studio: BMCA active — cf. plugins/2110_io/docker/patch_ptp_bmca_active.py.
 * Each port follows its best qualified master; only the SLAVE port writes the shared clock. */
static int bobi_bmca_mode = -1;   /* -1 not read yet, 0 shadow (default), 1 active (PTP_BMCA=active) */
static int bobi_writer_port = -1; /* port of the last write, -1 none yet */
static uint64_t bobi_writer_changes;

static bool bobi_bmca_active(void) {
  if (bobi_bmca_mode < 0) {
    const char* e = getenv("PTP_BMCA");
    bobi_bmca_mode = (e && !strcmp(e, "active")) ? 1 : 0;
    notice("%s, BMCA %s\n", __func__,
           bobi_bmca_mode ? "ACTIVE: best qualified master per port, one writer (the SLAVE port)"
                          : "shadow only (PTP_BMCA != active): upstream master choice, every port writes");
  }
  return bobi_bmca_mode == 1;
}

/* best qualified entry of one port (Erbest); caller holds bobi_bmca_lock */
static const struct bobi_fm* bobi_fm_erbest(int port, uint64_t now) {
  const struct bobi_fm* best = NULL;
  for (int i = 0; i < BOBI_FM_MAX; i++) {
    const struct bobi_fm* e = &bobi_fm_tab[port][i];
    if (bobi_fm_qualified(e, now) && (!best || bobi_bmca_cmp(e, port, best, port) < 0)) best = e;
  }
  return best;
}

/* The writer moves to this port: hand over the servo drift and the phc2sys state, so the clock
 * keeps the rate it runs at. Caller holds bobi_bmca_lock. */
static void bobi_writer_takeover(struct mt_ptp_impl* ptp) {
  struct mtl_main_impl* impl = ptp->impl;
  int nports = mt_num_ports(impl);
  struct mt_ptp_impl* prev = NULL;
  if (bobi_writer_port >= 0 && bobi_writer_port < nports) prev = mt_get_ptp(impl, bobi_writer_port);
  if (prev && prev != ptp) {
    memset(&ptp->servo, 0, sizeof(ptp->servo)); /* re-acquire: 2 samples, drift, JUMP, LOCK */
    if (prev->servo.count >= 4) ptp->servo.drift = prev->servo.drift;
  }
  for (int p = 0; p < nports; p++) {
    struct mt_ptp_impl* h = mt_get_ptp(impl, p);
    if (!h || h == ptp || !h->phc2sys_active) continue;
    ptp->phc2sys = h->phc2sys; /* one system clock, one phc2sys: its state follows the writer */
    ptp->phc2sys_active = true;
    h->phc2sys_active = false;
  }
  notice("%s(%d), BMCA: this port now writes the clock (was %d), servo drift %.1f ppb handed over%s\n",
         __func__, ptp->port, bobi_writer_port, ptp->servo.drift,
         ptp->phc2sys_active ? ", phc2sys follows" : "");
  if (bobi_writer_port >= 0) bobi_writer_changes++;
  bobi_writer_port = ptp->port;
}

/* -1: shadow mode, upstream path, no lock. 0 / 1: PASSIVE / writer, bobi_bmca_lock HELD until
 * bobi_ptp_role_end. Writer = the SLAVE port, and only while its master IS the Ebest parent: during
 * the one Announce interval a port takes to adopt a new parent, nobody writes. */
static int bobi_ptp_role_begin(struct mt_ptp_impl* ptp) {
  if (!bobi_bmca_active()) return -1;
  pthread_mutex_lock(&bobi_bmca_lock);
  if ((int)ptp->port != bobi_bmca_port || !ptp->master_initialized ||
      !ptp_port_id_equal(&bobi_bmca_best.src, &ptp->master_port_id))
    return 0;
  if (bobi_writer_port != (int)ptp->port) bobi_writer_takeover(ptp);
  return 1;
}

static void bobi_ptp_role_end(int role) {
  if (role >= 0) pthread_mutex_unlock(&bobi_bmca_lock);
}

/* Step 3. true = drop this message (an Announce that must not become this port's master). */
static bool bobi_bmca_select(struct mt_ptp_impl* ptp, struct mt_ptp_header* hdr) {
  if (!bobi_bmca_active()) return false;
  bool drop = false;
  uint64_t now = mt_get_monotonic_time();
  pthread_mutex_lock(&bobi_bmca_lock);
  const struct bobi_fm* erb = bobi_fm_erbest(ptp->port, now);
  if (ptp->master_initialized &&
      (!erb || !ptp_port_id_equal((struct mt_ptp_port_id*)&erb->src, &ptp->master_port_id))) {
    const uint8_t* m = ptp->master_port_id.clock_identity.id;
    notice("%s(%d), BMCA: master %02x%02x%02x.%02x%02x.%02x%02x%02x-%u %s, released\n", __func__,
           ptp->port, m[0], m[1], m[2], m[3], m[4], m[5], m[6], m[7],
           ntohs(ptp->master_port_id.port_number), erb ? "beaten" : "expired");
    ptp->master_initialized = false;
    rte_eal_alarm_cancel(ptp_sync_timeout_handler, ptp);
    rte_eal_alarm_cancel(ptp_monitor_handler, ptp);
    ptp_t_result_clear(ptp);
    ptp_expect_result_clear(ptp);
    ptp_result_reset(ptp);
  }
  /* upstream adopts the first Announce it parses with no master: let it see only the best one */
  if (hdr->message_type == PTP_ANNOUNCE && !ptp->master_initialized)
    drop = !erb || !ptp_port_id_equal((struct mt_ptp_port_id*)&erb->src,
                                      &hdr->source_port_identity);
  pthread_mutex_unlock(&bobi_bmca_lock);
  return drop;
}

/* The port whose measurements describe the shared clock, for mtl_rx (published offset, TX gate):
 * the writer in active mode, port 0 otherwise and before the first write. Upstream, port 0 is the
 * only port that disciplines the frequency; in active mode a port that never writes says nothing
 * about the clock, and once its leg is down its last values stay frozen. */
int mt_bobi_ptp_clock_port(struct mtl_main_impl* impl) {
  (void)impl;
  if (!bobi_bmca_active()) return 0;
  int p = __atomic_load_n(&bobi_writer_port, __ATOMIC_RELAXED);
  return p >= 0 ? p : 0;
}

'''
c = c.replace(SIG, BODY + SIG, 1)

# ── 4. hook after the shadow's observation ────────────────────────────────────────────────────
HOOK = "  bobi_bmca_observe(ptp, hdr);\n"
unique(c, HOOK, "BMCA shadow hook in mt_ptp_parse")
c = c.replace(HOOK, HOOK +
              "  /* bobi.studio: BMCA active — the port follows its best qualified master only */\n"
              "  if (bobi_bmca_select(ptp, hdr)) return 0;\n", 1)

# ── 5. publish the mode and the writer in the shadow's JSON ───────────────────────────────────
J = '  int n = snprintf(buf, len, "{\\"qualified\\": [");\n'
unique(c, J, "head of mt_bobi_ptp_bmca_json")
c = c.replace(J,
              '  /* bobi.studio: BMCA active — mode and writer first */\n'
              '  int n = snprintf(buf, len, "{\\"mode\\": \\"%s\\", \\"writer_port\\": ",\n'
              '                   bobi_bmca_active() ? "active" : "shadow");\n'
              '  if (bobi_writer_port >= 0)\n'
              '    n += snprintf(buf + n, len - n, "%d", bobi_writer_port);\n'
              '  else\n'
              '    n += snprintf(buf + n, len - n, "null");\n'
              '  if (n < len)\n'
              '    n += snprintf(buf + n, len - n, ", \\"writer_changes\\": %" PRIu64 ", \\"qualified\\": [",\n'
              '                  bobi_writer_changes);\n', 1)

open(F, "w").write(c)
print("patch PTP BMCA active: applied (best qualified master per port, one writer; on with "
      "PTP_BMCA=active, off by default)")
