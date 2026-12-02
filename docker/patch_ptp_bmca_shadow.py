#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied at the bobi-mtl build, BEFORE ./build.sh, AFTER
# patch_ptp_domain_utc).
#
# BMCA IN SHADOW — computes and PUBLISHES the master an IEEE 1588 BMCA would choose, and NEVER acts.
# Step 2 of docs/chantiers/BMCA_LIBMTL.md.
#
# ── Why a shadow first ────────────────────────────────────────────────────────────────────────
# libmtl has no BMCA: it locks onto the first Announce heard and keeps it until the daemon
# restarts. The node has no fallback clock, so changing who disciplines the PHC must first be
# watched on the real network: this patch only computes, logs and exports. The PHC, the servo and
# libmtl's own master choice are untouched — the Sync/Follow_Up/Delay_Resp path is not reached.
#
# ── What is computed (IEEE 1588-2008 §9.3, slave-only clock, ST 2059-2 makes no change) ───────
#  · Per port, a foreign-master table (8 entries) fed by the Announces that passed the domain
#    filter (patch_ptp_domain_utc). Announces with stepsRemoved >= 255 are ignored (§9.3.2.5).
#  · Qualification: 2 Announces within 4 announce intervals (FOREIGN_MASTER_THRESHOLD / TIME_WINDOW).
#  · Expiry: no Announce for announceReceiptTimeout (3, the ST 2059-2 default) intervals.
#    The interval is read from each Announce (logMessageInterval), never hard-coded.
#  · Dataset comparison §9.3.4: different GMs → priority1, clockClass, clockAccuracy,
#    offsetScaledLogVariance, priority2, GM identity; same GM → stepsRemoved, then sender port
#    identity, then the receiving port. Smaller wins everywhere.
#  · The best of all ports (Ebest) gives the ONE port that would be SLAVE: the 2022-7 pair shares
#    one timer, so it is one clock with two ports.
#  · Re-evaluated on every PTP message of the domain (8 Sync/s per port), so an expiry is seen
#    within one Sync interval. No master anywhere = holdover, published as slave_port null.
#
# ── Published ─────────────────────────────────────────────────────────────────────────────────
#  · Log: one notice per change of choice, saying whether libmtl's actual master agrees.
#  · `mt_bobi_ptp_bmca_json(impl, buf, len)`: a JSON object for mtl_ports.json → :8080 ptp.bmca_shadow.
#
# Process-wide statics under one mutex: one MTL instance per mtl_rx process, the ports may be
# parsed from different threads, and the getter is called from mtl_rx's stats thread.

import sys

F = "lib/src/mt_ptp.c"
MARK = "bobi.studio: BMCA shadow"

c = open(F).read()
if MARK in c:
    print("patch PTP BMCA shadow: already applied"); sys.exit(0)


def unique(text, anchor, what):
    n = text.count(anchor)
    if n != 1:
        print("patch PTP BMCA shadow: ERROR — anchor for %s found %d times, expected 1 "
              "(upstream or patch-order shape changed: DO NOT force)" % (what, n))
        sys.exit(1)


# ── the shadow BMCA, right before mt_ptp_parse ────────────────────────────────────────────────
SIG = "int mt_ptp_parse(struct mt_ptp_impl* ptp, struct mt_ptp_header* hdr, bool vlan,"
unique(c, SIG, "mt_ptp_parse signature")
BODY = r'''/* bobi.studio: BMCA shadow — cf. plugins/2110_io/docker/patch_ptp_bmca_shadow.py.
 * Computes the master an IEEE 1588 BMCA would choose; never touches the clock. */
#define BOBI_FM_MAX 8
#define BOBI_FM_THRESHOLD_WINDOW 4 /* 2 Announces within 4 intervals qualify */
#define BOBI_FM_RECEIPT_TIMEOUT 3  /* announceReceiptTimeout, ST 2059-2 default */
#define BOBI_FM_FORGET 16          /* an entry silent for 16 intervals is dropped */
#define BOBI_FM_NS_PER_S 1000000000ULL /* NS_PER_S comes from DPDK, its type is not ours */

struct bobi_fm {
  bool used;
  struct mt_ptp_port_id src; /* sender port = parent if chosen */
  struct mt_ptp_clock_id gm;
  uint8_t prio1, cls, acc, prio2;
  uint16_t var, steps; /* host order */
  int8_t log_ai;
  uint64_t t_prev, t_last; /* the two last receptions, monotonic ns */
};

static pthread_mutex_t bobi_bmca_lock = PTHREAD_MUTEX_INITIALIZER;
static struct bobi_fm bobi_fm_tab[MTL_PORT_MAX][BOBI_FM_MAX];
static int bobi_bmca_port = -1; /* shadow SLAVE port, -1 = no master (holdover) */
static struct bobi_fm bobi_bmca_best;
static uint64_t bobi_bmca_changes, bobi_bmca_change_ns, bobi_bmca_log_ns, bobi_bmca_quiet;
static bool bobi_bmca_pending; /* a change not logged yet */

static uint64_t bobi_fm_interval_ns(const struct bobi_fm* e) {
  int l = e->log_ai;
  if (l < -7 || l > 7) l = 0; /* 0x7F = unspecified: assume 1 s, the conservative side */
  return l >= 0 ? (BOBI_FM_NS_PER_S << l) : (BOBI_FM_NS_PER_S >> -l);
}

static bool bobi_fm_qualified(const struct bobi_fm* e, uint64_t now) {
  uint64_t iv = bobi_fm_interval_ns(e);
  if (!e->used || !e->t_prev) return false;
  if (e->t_last - e->t_prev > BOBI_FM_THRESHOLD_WINDOW * iv) return false;
  return now - e->t_last <= BOBI_FM_RECEIPT_TIMEOUT * iv;
}

/* The criterion that decided a comparison, for the UI's "why this master" (JSON decided_by).
 * Computed by THE comparison itself, so the explanation can never describe another election. */
static const char* const bobi_bmca_why_name[] = {
    "tie",       "priority1",   "clock_class",   "clock_accuracy", "variance",
    "priority2", "gm_identity", "steps_removed", "sender",         "receiver"};
#define BOBI_WHY(w) (why ? (*why = (w)) : 0)

/* < 0: a is better, > 0: b is better (IEEE 1588-2008 §9.3.4, slave-only receiver). `why`, when not
 * NULL, receives the index in bobi_bmca_why_name of the criterion that decided. */
static int bobi_bmca_cmp_why(const struct bobi_fm* a, int a_port, const struct bobi_fm* b,
                             int b_port, int* why) {
  int d = memcmp(&a->gm, &b->gm, sizeof(a->gm));
  if (d) {
    if (a->prio1 != b->prio1) return BOBI_WHY(1), a->prio1 < b->prio1 ? -1 : 1;
    if (a->cls != b->cls) return BOBI_WHY(2), a->cls < b->cls ? -1 : 1;
    if (a->acc != b->acc) return BOBI_WHY(3), a->acc < b->acc ? -1 : 1;
    if (a->var != b->var) return BOBI_WHY(4), a->var < b->var ? -1 : 1;
    if (a->prio2 != b->prio2) return BOBI_WHY(5), a->prio2 < b->prio2 ? -1 : 1;
    return BOBI_WHY(6), d < 0 ? -1 : 1;
  }
  if (a->steps != b->steps) return BOBI_WHY(7), a->steps < b->steps ? -1 : 1;
  d = memcmp(&a->src, &b->src, sizeof(a->src)); /* octet string order, as the standard */
  if (d) return BOBI_WHY(8), d < 0 ? -1 : 1;
  if (a_port == b_port) return BOBI_WHY(0), 0;
  return BOBI_WHY(9), a_port < b_port ? -1 : 1;
}

static int bobi_bmca_cmp(const struct bobi_fm* a, int a_port, const struct bobi_fm* b,
                         int b_port) {
  return bobi_bmca_cmp_why(a, a_port, b, b_port, NULL);
}

static void bobi_fm_record(enum mtl_port port, struct mt_ptp_announce_msg* msg, uint64_t now) {
  struct bobi_fm* t = bobi_fm_tab[port];
  struct bobi_fm* e = NULL;
  uint16_t steps = ntohs(msg->steps_removed);
  if (steps >= 255) return;
  for (int i = 0; i < BOBI_FM_MAX; i++)
    if (t[i].used && ptp_port_id_equal(&t[i].src, &msg->hdr.source_port_identity)) e = &t[i];
  if (!e) { /* a free slot, else the longest silent if it left the qualification window */
    for (int i = 0; i < BOBI_FM_MAX && !e; i++)
      if (!t[i].used) e = &t[i];
    if (!e) {
      e = &t[0];
      for (int i = 1; i < BOBI_FM_MAX; i++)
        if (t[i].t_last < e->t_last) e = &t[i];
      /* Every slot still live: the newcomer is dropped. Evicting a live entry instead makes 9
       * sources at the same rate evict each other in turn, and none ever qualifies. */
      if (now - e->t_last <= BOBI_FM_THRESHOLD_WINDOW * bobi_fm_interval_ns(e)) {
        static uint64_t full_log_ns;
        if (now - full_log_ns > 10 * BOBI_FM_NS_PER_S) {
          warn("%s(%d), BMCA shadow: foreign-master table full (%d live), a new master is not heard\n",
               __func__, port, BOBI_FM_MAX);
          full_log_ns = now;
        }
        return;
      }
    }
    memset(e, 0, sizeof(*e));
    e->used = true;
    e->src = msg->hdr.source_port_identity;
  }
  e->gm = msg->grandmaster_identity;
  e->prio1 = msg->grandmaster_priority1;
  e->cls = msg->grandmaster_clock_quality.clock_class;
  e->acc = msg->grandmaster_clock_quality.clock_accuracy;
  e->var = ntohs(msg->grandmaster_clock_quality.offset_scaled_log_variance);
  e->prio2 = msg->grandmaster_priority2;
  e->steps = steps;
  e->log_ai = msg->hdr.log_message_interval;
  e->t_prev = e->t_last;
  e->t_last = now;
}

static void bobi_bmca_eval(struct mt_ptp_impl* ptp, uint64_t now) {
  int best_port = -1;
  const struct bobi_fm* best = NULL;
  for (int p = 0; p < MTL_PORT_MAX; p++) {
    for (int i = 0; i < BOBI_FM_MAX; i++) {
      struct bobi_fm* e = &bobi_fm_tab[p][i];
      if (e->used && now - e->t_last > BOBI_FM_FORGET * bobi_fm_interval_ns(e)) e->used = false;
      if (!bobi_fm_qualified(e, now)) continue;
      if (!best || bobi_bmca_cmp(e, p, best, best_port) < 0) {
        best = e;
        best_port = p;
      }
    }
  }
  bool same = best_port == bobi_bmca_port &&
              (best_port < 0 || ptp_port_id_equal((struct mt_ptp_port_id*)&best->src,
                                                  &bobi_bmca_best.src));
  if (best) bobi_bmca_best = *best;
  if (!same) {
    bobi_bmca_port = best_port;
    bobi_bmca_changes++;
    bobi_bmca_change_ns = now;
    if (bobi_bmca_pending) bobi_bmca_quiet++; /* the previous choice was never logged */
    bobi_bmca_pending = true;
  }
  /* At most one line per second, so a flapping choice cannot flood the log; the choice it settles
   * on is still logged, at most 1 s late, since this runs on every message. */
  if (!bobi_bmca_pending || now - bobi_bmca_log_ns < BOBI_FM_NS_PER_S) return;
  bobi_bmca_pending = false;
  bobi_bmca_log_ns = now;
  if (best_port < 0) {
    warn("%s, BMCA shadow: no qualified master on any port (holdover), %" PRIu64
         " unlogged changes\n",
         __func__, bobi_bmca_quiet);
  } else {
    const uint8_t* s = best->src.clock_identity.id;
    const uint8_t* g = best->gm.id;
    struct mt_ptp_impl* sp = mt_get_ptp(ptp->impl, best_port);
    bool agree = sp && sp->master_initialized &&
                 ptp_port_id_equal((struct mt_ptp_port_id*)&best->src, &sp->master_port_id);
    notice("%s, BMCA shadow: SLAVE would be port %d, parent %02x%02x%02x.%02x%02x.%02x%02x%02x-%u,"
           " GM %02x%02x%02x.%02x%02x.%02x%02x%02x class %u prio1 %u steps %u; libmtl %s (%" PRIu64
           " unlogged changes)\n",
           __func__, best_port, s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
           ntohs(best->src.port_number), g[0], g[1], g[2], g[3], g[4], g[5], g[6], g[7],
           best->cls, best->prio1, best->steps,
           agree ? "follows the same master" : "follows ANOTHER master on that port",
           bobi_bmca_quiet);
  }
  bobi_bmca_quiet = 0;
}

static void bobi_bmca_observe(struct mt_ptp_impl* ptp, struct mt_ptp_header* hdr) {
  uint64_t now = mt_get_monotonic_time();
  pthread_mutex_lock(&bobi_bmca_lock);
  if (hdr->message_type == PTP_ANNOUNCE)
    bobi_fm_record(ptp->port, (struct mt_ptp_announce_msg*)hdr, now);
  bobi_bmca_eval(ptp, now);
  pthread_mutex_unlock(&bobi_bmca_lock);
}

/* The shadow choice as a JSON object, for mtl_rx (mtl_ports.json → :8080 ptp.bmca_shadow).
 * Returns the length written, or -1. "agrees": whether libmtl's actual master on the shadow SLAVE
 * port is the shadow parent — false is precisely what the shadow step is here to catch. */
int mt_bobi_ptp_bmca_json(struct mtl_main_impl* impl, char* buf, int len) {
  if (!impl || !buf || len < 64) return -1;
  int nports = mt_num_ports(impl);
  uint64_t now = mt_get_monotonic_time();
  pthread_mutex_lock(&bobi_bmca_lock);
  int n = snprintf(buf, len, "{\"qualified\": [");
  for (int p = 0; p < nports && n < len; p++) {
    int q = 0, h = 0;
    for (int i = 0; i < BOBI_FM_MAX; i++) {
      h += bobi_fm_tab[p][i].used;
      q += bobi_fm_qualified(&bobi_fm_tab[p][i], now);
    }
    n += snprintf(buf + n, len - n, "%s[%d, %d]", p ? ", " : "", q, h);
  }
  if (n < len)
    n += snprintf(buf + n, len - n, "], \"changes\": %" PRIu64 ", \"since_change_s\": %.1f",
                  bobi_bmca_changes,
                  bobi_bmca_changes ? (double)(now - bobi_bmca_change_ns) / BOBI_FM_NS_PER_S : -1.0);
  const struct bobi_fm* elected = NULL; /* the elected entry in the table, if still there */
  if (bobi_bmca_port < 0) {
    if (n < len) n += snprintf(buf + n, len - n, ", \"slave_port\": null");
  } else if (n < len) {
    const struct bobi_fm* b = &bobi_bmca_best;
    const uint8_t* s = b->src.clock_identity.id;
    const uint8_t* g = b->gm.id;
    struct mt_ptp_impl* sp = mt_get_ptp(impl, bobi_bmca_port);
    bool agree = sp && sp->master_initialized &&
                 ptp_port_id_equal((struct mt_ptp_port_id*)&b->src, &sp->master_port_id);
    n += snprintf(buf + n, len - n,
                  ", \"slave_port\": %d, \"parent\": \"%02X-%02X-%02X-%02X-%02X-%02X-%02X-%02X:%u\""
                  ", \"gm_identity\": \"%02X-%02X-%02X-%02X-%02X-%02X-%02X-%02X\""
                  ", \"priority1\": %u, \"clock_class\": %u, \"clock_accuracy\": %u"
                  ", \"variance\": %u, \"priority2\": %u, \"steps_removed\": %u, \"agrees\": %s",
                  bobi_bmca_port, s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
                  ntohs(b->src.port_number), g[0], g[1], g[2], g[3], g[4], g[5], g[6], g[7],
                  b->prio1, b->cls, b->acc, b->var, b->prio2, b->steps, agree ? "true" : "false");
    for (int i = 0; i < BOBI_FM_MAX; i++) {
      const struct bobi_fm* e = &bobi_fm_tab[bobi_bmca_port][i];
      if (e->used && ptp_port_id_equal((struct mt_ptp_port_id*)&e->src,
                                       (struct mt_ptp_port_id*)&b->src))
        elected = e;
    }
  }
  /* Why: the criterion between the elected master and the best of the other qualified ones (the
   * runner-up). null when there is no election (none, or a single qualified master). */
  const struct bobi_fm* second = NULL;
  int second_port = -1;
  for (int p = 0; p < nports && elected; p++)
    for (int i = 0; i < BOBI_FM_MAX; i++) {
      const struct bobi_fm* e = &bobi_fm_tab[p][i];
      if (e == elected || !bobi_fm_qualified(e, now)) continue;
      if (!second || bobi_bmca_cmp(e, p, second, second_port) < 0) {
        second = e;
        second_port = p;
      }
    }
  if (second && n < len) {
    int why = 0;
    bobi_bmca_cmp_why(elected, bobi_bmca_port, second, second_port, &why);
    n += snprintf(buf + n, len - n, ", \"decided_by\": \"%s\"", bobi_bmca_why_name[why]);
  } else if (n < len) {
    n += snprintf(buf + n, len - n, ", \"decided_by\": null");
  }
  /* Every master heard, qualified or not, so the UI can show what the election compared. Stops
   * short of the buffer's end rather than lose the whole object: "truncated" says so. */
  bool truncated = false;
  if (n < len) n += snprintf(buf + n, len - n, ", \"candidates\": [");
  int nc = 0;
  for (int p = 0; p < nports && n < len && !truncated; p++)
    for (int i = 0; i < BOBI_FM_MAX; i++) {
      const struct bobi_fm* e = &bobi_fm_tab[p][i];
      if (!e->used) continue;
      if (len - n < 384) {
        truncated = true;
        break;
      }
      const uint8_t* s = e->src.clock_identity.id;
      const uint8_t* g = e->gm.id;
      n += snprintf(buf + n, len - n,
                    "%s{\"port\": %d, \"src\": \"%02X-%02X-%02X-%02X-%02X-%02X-%02X-%02X:%u\""
                    ", \"gm_identity\": \"%02X-%02X-%02X-%02X-%02X-%02X-%02X-%02X\""
                    ", \"priority1\": %u, \"clock_class\": %u, \"clock_accuracy\": %u"
                    ", \"variance\": %u, \"priority2\": %u, \"steps_removed\": %u"
                    ", \"log_interval\": %d, \"age_s\": %.1f, \"qualified\": %s, \"elected\": %s"
                    ", \"runner_up\": %s}",
                    nc++ ? ", " : "", p, s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
                    ntohs(e->src.port_number), g[0], g[1], g[2], g[3], g[4], g[5], g[6], g[7],
                    e->prio1, e->cls, e->acc, e->var, e->prio2, e->steps, e->log_ai,
                    (double)(now - e->t_last) / BOBI_FM_NS_PER_S,
                    bobi_fm_qualified(e, now) ? "true" : "false", e == elected ? "true" : "false",
                    e == second ? "true" : "false");
    }
  if (n < len) n += snprintf(buf + n, len - n, "], \"truncated\": %s}", truncated ? "true" : "false");
  pthread_mutex_unlock(&bobi_bmca_lock);
  return n < len ? n : -1;
}

'''
c = c.replace(SIG, BODY + SIG, 1)

# ── hook: every message of the domain, right after the domain filter, before master logic ─────
HOOK = ("  if (!bobi_ptp_domain_ok(ptp, hdr)) return -EINVAL;\n")
unique(c, HOOK, "domain filter in mt_ptp_parse (patch_ptp_domain_utc must run first)")
c = c.replace(HOOK, HOOK +
              "  /* bobi.studio: BMCA shadow — record Announces and re-evaluate; never acts */\n"
              "  bobi_bmca_observe(ptp, hdr);\n", 1)

open(F, "w").write(c)
print("patch PTP BMCA shadow: applied (foreign-master tables, IEEE 1588 comparison, computed and "
      "published only)")
