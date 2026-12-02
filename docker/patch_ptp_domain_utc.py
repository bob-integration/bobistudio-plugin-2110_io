#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied at the bobi-mtl build, BEFORE ./build.sh, AFTER
# patch_ptp_phc_servo_bound).
#
# PTP DOMAIN FILTER + currentUtcOffset KEPT IN STEP WITH THE CURRENT MASTER.
# Step 1 of docs/chantiers/BMCA_LIBMTL.md.
#
# ── What libmtl does today (pinned SHA, read 2026-11-11) ───────────────────────────────────────
#  · NO DOMAIN FILTER. `ptp_parse_sync` ADOPTS the domain of whatever Sync arrives
#    (`t1_domain_number = msg->hdr.domain_number`) and echoes it in its Delay_Req. Our configured
#    domain (node_interfaces.ptp_domain, 127 = ST 2059-2) is never handed to libmtl. With no BMCA
#    either, the FIRST Announce heard — any domain — becomes the master until the daemon restarts.
#  · currentUtcOffset FROZEN at that first Announce, and taken without looking at the
#    currentUtcOffsetValid flag. Measured on dl360-1: -88, constant across restarts. The Announce
#    layout was checked by compiling the real structs (header 34 B, currentUtcOffset at byte 44, as
#    the standard says): -88 is genuinely what the boundary clock sends, not a misread.
#
# ── What this patch changes, and nothing else ──────────────────────────────────────────────────
#  A. Every PTP message whose domain differs from PTP_DOMAIN (environment, set by the orchestrator)
#     is dropped in `mt_ptp_parse`, BEFORE master selection — Announce included, so a clock from
#     another domain can no longer be "the first one heard". PTP_DOMAIN unset, empty or invalid:
#     no filter, behaviour strictly unchanged (and said once in the log).
#  B. Each Announce from the CURRENT master refreshes currentUtcOffset (it was frozen at the first
#     one). The currentUtcOffsetValid flag (IEEE 1588 flagField, octet 1, bit 2) and the value are
#     logged on change, so whether the boundary clock vouches for its -88 is read in the log, not
#     guessed. The value is followed whatever the flag: upstream already takes the first one
#     unconditionally, and gating only the refresh would be a half-truth. Exporting the flag to the
#     orchestrator belongs to step 5 (telemetry).
#
# Process-wide statics: one MTL instance per mtl_rx process, and both ports of a 2022-7 pair are
# ONE PTP clock, so one domain.

import sys

F = "lib/src/mt_ptp.c"
MARK = "bobi.studio: PTP domain + UTC offset"

c = open(F).read()
if MARK in c:
    print("patch PTP domain + UTC: already applied"); sys.exit(0)


def unique(text, anchor, what):
    n = text.count(anchor)
    if n != 1:
        print("patch PTP domain + UTC: ERROR — anchor for %s found %d times, expected 1 "
              "(upstream or patch-order shape changed: DO NOT force)" % (what, n))
        sys.exit(1)


# ── helpers, right before ptp_parse_announce (ptp_port_id_equal is defined above it) ──────────
SIG = "static int ptp_parse_announce(struct mt_ptp_impl* ptp, struct mt_ptp_announce_msg* msg,"
unique(c, SIG, "ptp_parse_announce signature")
HELPERS = r'''/* bobi.studio: PTP domain + UTC offset — cf. plugins/2110_io/docker/patch_ptp_domain_utc.py.
 * libmtl had no domain filter (it adopted the domain of whatever Sync arrived) and froze
 * currentUtcOffset at the first Announce, flag unread. */
static int bobi_ptp_domain = -2; /* -2 not read yet, -1 no filter, 0..255 configured */

static int bobi_ptp_domain_get(void) {
  if (bobi_ptp_domain == -2) {
    const char* e = getenv("PTP_DOMAIN");
    char* end = NULL;
    long v = (e && *e) ? strtol(e, &end, 10) : -1;
    if (e && *e && end && !*end && v >= 0 && v <= 255) {
      bobi_ptp_domain = (int)v;
      info("%s, PTP domain filter: only domain %d is heard\n", __func__, bobi_ptp_domain);
    } else {
      bobi_ptp_domain = -1;
      warn("%s, PTP_DOMAIN unset or invalid: no domain filter, any master of any domain\n",
           __func__);
    }
  }
  return bobi_ptp_domain;
}

static bool bobi_ptp_domain_ok(struct mt_ptp_impl* ptp, struct mt_ptp_header* hdr) {
  static uint64_t last_ns[MTL_PORT_MAX], quiet[MTL_PORT_MAX];
  int d = bobi_ptp_domain_get();
  if (d < 0 || hdr->domain_number == d) return true;
  enum mtl_port port = ptp->port;
  uint64_t now = mt_get_monotonic_time();
  if (now - last_ns[port] > 10ULL * NS_PER_S) {
    warn("%s(%d), PTP message type %d from domain %d dropped (configured %d, %" PRIu64
         " more since last report)\n",
         __func__, port, hdr->message_type, hdr->domain_number, d, quiet[port]);
    last_ns[port] = now;
    quiet[port] = 0;
  } else {
    quiet[port]++;
  }
  return false;
}

static void bobi_ptp_utc_refresh(struct mt_ptp_impl* ptp, struct mt_ptp_announce_msg* msg) {
  static bool reported[MTL_PORT_MAX];
  static int8_t seen_valid[MTL_PORT_MAX];
  static int16_t seen_off[MTL_PORT_MAX];
  enum mtl_port port = ptp->port;
  const uint8_t* flags = (const uint8_t*)&msg->hdr.flag_field; /* wire order: octet 0, octet 1 */
  int8_t valid = (flags[1] & 0x04) ? 1 : 0;                   /* currentUtcOffsetValid */
  int16_t off = (int16_t)ntohs(msg->current_utc_offset);
  if (!reported[port] || valid != seen_valid[port] || off != seen_off[port]) {
    notice("%s(%d), master currentUtcOffset %d, currentUtcOffsetValid %s\n", __func__, port, off,
           valid ? "set" : "CLEAR (the master does not vouch for this value)");
    reported[port] = true;
    seen_valid[port] = valid;
    seen_off[port] = off;
  }
  ptp->master_utc_offset = off;
}

'''
c = c.replace(SIG, HELPERS + SIG, 1)

# ── B : refresh from the CURRENT master at the end of ptp_parse_announce ───────────────────────
END_ANN = ("      mt_if(ptp->impl, port)->ptp_get_time_fn = ptp_from_eth;\n"
           "  }\n"
           "\n"
           "  return 0;\n"
           "}\n")
unique(c, END_ANN, "end of ptp_parse_announce")
c = c.replace(END_ANN,
              "      mt_if(ptp->impl, port)->ptp_get_time_fn = ptp_from_eth;\n"
              "  }\n"
              "\n"
              "  /* bobi.studio: PTP domain + UTC offset — follow the CURRENT master, log its validity flag */\n"
              "  if (ptp_port_id_equal(&msg->hdr.source_port_identity, &ptp->master_port_id))\n"
              "    bobi_ptp_utc_refresh(ptp, msg);\n"
              "\n"
              "  return 0;\n"
              "}\n", 1)

# ── A : domain filter at the top of mt_ptp_parse, before any master logic ──────────────────────
TOP = ("  if (!ptp->active) return 0;\n"
       "\n"
       "  dbg(\"%s(%d), message_type %d\\n\", __func__, port, hdr->message_type);\n")
unique(c, TOP, "head of mt_ptp_parse")
c = c.replace(TOP,
              "  if (!ptp->active) return 0;\n"
              "  /* bobi.studio: PTP domain + UTC offset — another domain never reaches master logic */\n"
              "  if (!bobi_ptp_domain_ok(ptp, hdr)) return -EINVAL;\n"
              "\n"
              "  dbg(\"%s(%d), message_type %d\\n\", __func__, port, hdr->message_type);\n", 1)

open(F, "w").write(c)
print("patch PTP domain + UTC: applied (domain filter from PTP_DOMAIN, currentUtcOffset followed "
      "from the current master, validity logged)")
