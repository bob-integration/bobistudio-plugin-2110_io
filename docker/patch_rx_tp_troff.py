#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied when building bobi-mtl, BEFORE ./build.sh).
#
# THE 2110-21 PROBE OF AN RX VIDEO SESSION JUDGES A SOURCE AGAINST THE TROFF IT DECLARES.
#
# ── Why (2026-12-03) ───────────────────────────────────────────────────────────────────────────
# ST 2110-21:2022 §8.2 lets a sender declare TROFF in its SDP: the offset of its first packet from
# the frame epoch. The libmtl timing parser always uses the default TRO (rv_tp_init: 43/1125 of a
# frame in 1080p) for two things: the fpt threshold (rv_tp_compliant, "fpt exceed tr_offset") and
# the start of the virtual receiver buffer drain (rv_tp_on_packet, tvd = epoch + tr_offset). A
# compliant sender with TROFF=4764 us is then reported "failed", and its vrx is meaningless.
#
# ── The fix ────────────────────────────────────────────────────────────────────────────────────
# Two exported functions set the tr_offset of a session's parser after its creation, from the
# st20 handle or from the st20p (pipeline) handle: mt_bobi_st20_rx_tp_tr_offset() and
# mt_bobi_st20p_rx_tp_tr_offset(). ns <= 0 only reads the current value back. latency_max moves by
# the same amount: a sender that shifts its emission by TROFF keeps its RTP stamp on the epoch, so
# its latency (fpt minus the RTP offset) grows by TROFF too. Nothing else changes, and a session
# whose SDP has no TROFF never calls them: behaviour unchanged.

import sys

FS = "lib/src/st2110/st_rx_video_session.c"
FP = "lib/src/st2110/pipeline/st20_pipeline_rx.c"
MARK = "/* bobi.studio: 2110-21 probe tr_offset from TROFF */"

s = open(FS).read()
if MARK in s:
    print("patch rx tp troff: already applied"); sys.exit(0)
p = open(FP).read()

for name, txt, needle in ((FS, s, "struct st_rx_video_session_handle_impl* s_impl = handle;"),
                          (FS, s, "MT_HANDLE_GUARD(s_impl, MT_HANDLE_RX_VIDEO, -EINVAL);"),
                          (FP, p, "MT_HANDLE_GUARD(ctx, MT_ST20_HANDLE_PIPELINE_RX, 0);"),
                          (FP, p, "ctx->transport")):
    if needle not in txt:
        print("patch rx tp troff: ERROR -- anchor '%s' not found in %s" % (needle, name))
        sys.exit(1)

s += "\n" + MARK + """
int mt_bobi_st20_rx_tp_tr_offset(st20_rx_handle handle, double ns, double* out_ns) {
  struct st_rx_video_session_handle_impl* s_impl = handle;
  int ret = 0;

  if (!handle) return -EINVAL;
  MT_HANDLE_GUARD(s_impl, MT_HANDLE_RX_VIDEO, -EINVAL);
  struct st_rx_video_session_impl* s = s_impl->impl;
  struct st_rx_video_tp* tp = s ? s->tp : NULL;
  if (!tp) {
    ret = -ENOENT; /* no timing parser on this session */
  } else {
    if (ns > 0 && ns < INT32_MAX) {
      int32_t delta = (int32_t)ns - tp->pass.tr_offset;
      tp->pass.tr_offset = (int32_t)ns;
      tp->pass.latency_max += delta;
      info("%s(%d), tr_offset %d ns from TROFF, latency_max %d ns\\n", __func__, s->idx,
           tp->pass.tr_offset, tp->pass.latency_max);
    }
    if (out_ns) *out_ns = tp->pass.tr_offset;
  }
  MT_HANDLE_RELEASE(s_impl);
  return ret;
}
"""

p += "\n" + MARK + """
extern int mt_bobi_st20_rx_tp_tr_offset(st20_rx_handle handle, double ns, double* out_ns);
int mt_bobi_st20p_rx_tp_tr_offset(st20p_rx_handle handle, double ns, double* out_ns) {
  struct st20p_rx_ctx* ctx = handle;
  int ret;

  if (!handle) return -EINVAL;
  MT_HANDLE_GUARD(ctx, MT_ST20_HANDLE_PIPELINE_RX, -EINVAL);
  ret = ctx->transport ? mt_bobi_st20_rx_tp_tr_offset(ctx->transport, ns, out_ns) : -ENOENT;
  MT_HANDLE_RELEASE(ctx);
  return ret;
}
"""

open(FS, "w").write(s)
open(FP, "w").write(p)
print("patch rx tp troff: OK (st20/st20p tr_offset setters for the 2110-21 probe)")
