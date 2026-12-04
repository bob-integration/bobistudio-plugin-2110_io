#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for DPDK ice (dropped into MTL's patches/dpdk/<ver>/, applied by build_dpdk.sh
# with `patch -p1` in name order, after MTL's own patches and 0100-bobi-studio-ice-tm-move-retry).
#
# KEEP AN E810 LINK UP ACROSS A PORT RESTART.
#
# ── Why (dl-360-1, E810 100G DPDK, 2026-12-03) ─────────────────────────────────────────────────
# Every rte_tm_hierarchy_commit() stops and restarts the whole port (ice_hierarchy_commit). On
# start, ice_dev_start() calls ice_dev_set_link_up(), i.e. ice_apply_link_speed(), which rewrites
# the PHY config with ICE_AQ_PHY_ENA_AUTO_LINK_UPDT and so restarts autonegotiation even on a link
# that is already up. A 100G link then needs ~7 s to come back (measured 6.7-6.9 s), during which
# every input of the port is deaf; one output changing format was enough to cause it.
#
# ── The fix ────────────────────────────────────────────────────────────────────────────────────
# ice_dev_set_link_up() returns at once when the link is already up (same safe link query as
# ice_get_init_link_status). A down link is brought up exactly as before. Paired with
# patch_ice_link_up_on_close (devarg link_state_on_close=up), the stop does not force it down
# either. Diff written and checked (patch -F0, no fuzz) against DPDK 26.07 + MTL's patches only.
#
# Idempotent (skip if already dropped); fail-fast if versions.env or patches/dpdk/<ver> is missing.
import sys
import pathlib

DIFF = '--- a/drivers/net/intel/ice/ice_ethdev.c\n+++ b/drivers/net/intel/ice/ice_ethdev.c\n@@ -5005,6 +5005,19 @@\n static int\n ice_dev_set_link_up(struct rte_eth_dev *dev)\n {\n+\t/* bobi.studio: keep link up\n+\t * ice_apply_link_speed() rewrites the PHY config with ICE_AQ_PHY_ENA_AUTO_LINK_UPDT, which\n+\t * restarts autonegotiation even when the link is already up. ice_dev_start() calls this on\n+\t * every start, so every rte_tm_hierarchy_commit() (stop + start of the whole port) dropped a\n+\t * 100G link for ~7 s (E810, dl-360-1, 2026-12-03). A link that is already up is left alone;\n+\t * a down link is brought up as before. Link speed changes while up are not applied here. */\n+\tstruct ice_pf *pf = ICE_DEV_PRIVATE_TO_PF(dev->data->dev_private);\n+\tbool enable_lse = dev->data->dev_conf.intr_conf.lsc ? true : false;\n+\tstruct ice_link_status link_status;\n+\n+\tif (ice_get_link_info_safe(pf, enable_lse, &link_status) == ICE_SUCCESS &&\n+\t    (link_status.link_info & ICE_AQ_LINK_UP))\n+\t\treturn 0;\n \treturn ice_apply_link_speed(dev);\n }\n \n'

PATCH_NAME = "0101-bobi-studio-ice-keep-link-up.patch"

versions_path = pathlib.Path("versions.env")
if not versions_path.exists():
    print("ERROR: versions.env not found in the MTL clone (cwd expected = /src/MTL, "
          "repository layout changed?)", file=sys.stderr)
    sys.exit(1)

dpdk_ver = None
for line in versions_path.read_text().splitlines():
    line = line.strip()
    if line.startswith("DPDK_VER="):
        dpdk_ver = line.split("=", 1)[1].strip()
        break
if not dpdk_ver:
    print("ERROR: DPDK_VER not found in versions.env", file=sys.stderr)
    sys.exit(1)
# Diff written and checked (patch -F0, no fuzz) against THIS DPDK version only. Another version
# must revalidate it: applied with fuzz, the neighbouring ice_tm patch nearly turned into a double
# free when moving from 26.03 to 26.07 (2026-11-11).
DPDK_VER_CIBLE = "26.07"
if dpdk_ver != DPDK_VER_CIBLE:
    print("ERROR: DPDK_VER=%s, this patch is written for %s -- revalidate it before extending it"
          % (dpdk_ver, DPDK_VER_CIBLE), file=sys.stderr)
    sys.exit(1)

patches_dir = pathlib.Path("patches") / "dpdk" / dpdk_ver
if not patches_dir.is_dir():
    print("ERROR: directory %s not found (DPDK_VER=%s, MTL repository layout changed?)"
          % (patches_dir, dpdk_ver), file=sys.stderr)
    sys.exit(1)

target = patches_dir / PATCH_NAME
if target.exists() and target.read_text() == DIFF:
    print("patch ice keep link up: already dropped (%s)" % target)
    sys.exit(0)

target.write_text(DIFF)
print("patch ice keep link up: dropped in %s (applied by build_dpdk.sh)" % target)
