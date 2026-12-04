#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
#
# bobi.studio patch for libmtl (applied when building bobi-mtl, BEFORE ./build.sh).
#
# KEEP THE E810 LINK UP WHEN THE PORT IS STOPPED (ice devarg link_state_on_close=up).
#
# ── Why (dl-360-1, E810 100G DPDK, 2026-12-03) ─────────────────────────────────────────────────
# A TM hierarchy commit stops and restarts the whole port (ice_hierarchy_commit). On stop, the ice
# PMD forces the link down unless it was up when the port was probed (ice_dev_stop: devarg
# link_state_on_close, default "initial" = pf->init_link_up). Under vfio-pci the 100G link takes
# 60-90 s to train (cf. patch_dev_link_wait), so it is down at probe time and every commit drops
# the link: 6.9 s to come back, measured, during which every input of the port is deaf.
#
# ── The fix ────────────────────────────────────────────────────────────────────────────────────
# dev_build_pci_devarg() appends ",link_state_on_close=up" to the -a argument of a port whose PCI
# device is an Intel E810 (ids read from sysfs, same list as app/mtl.py). Only the ice PMD knows
# this devarg: another PMD would refuse to probe the port, hence the id check rather than a
# blanket append. Leaving the link up after the process exits is what the kernel driver does too.

import sys

F = "lib/src/dev/mt_dev.c"
MARK = "/* bobi.studio: ice link up on close */"

c = open(F).read()
if MARK in c:
    print("patch ice link up on close: already applied"); sys.exit(0)

OLD = """static void dev_build_pci_devarg(const struct mtl_init_params* p, enum mtl_port port,
                                 char* out, size_t len) {
  uint32_t rl_burst_size = p->port_params[port].rl_burst_size;

  if (rl_burst_size)
    snprintf(out, len, "%s,rl_burst_size=%u", p->port[port], rl_burst_size);
  else
    snprintf(out, len, "%s", p->port[port]);
}
"""
NEW = MARK + """
/* Is the PCI function `bdf` an Intel E810 (ice PMD)? Ids as in app/mtl.py (E810 set). */
static bool bobi_pci_is_e810(const char* bdf) {
  static const unsigned int ids[] = {0x1592, 0x1593, 0x1599, 0x159a, 0x159b,
                                     0x159c, 0x1891, 0x188a, 0x188b, 0x188c};
  char path[160];
  unsigned int vendor = 0, device = 0;
  FILE* f;
  snprintf(path, sizeof(path), "/sys/bus/pci/devices/%s/vendor", bdf);
  if (!(f = fopen(path, "r"))) return false;
  if (fscanf(f, "%x", &vendor) != 1) vendor = 0;
  fclose(f);
  snprintf(path, sizeof(path), "/sys/bus/pci/devices/%s/device", bdf);
  if (!(f = fopen(path, "r"))) return false;
  if (fscanf(f, "%x", &device) != 1) device = 0;
  fclose(f);
  if (vendor != 0x8086) return false;
  for (size_t i = 0; i < sizeof(ids) / sizeof(ids[0]); i++)
    if (device == ids[i]) return true;
  return false;
}

static void dev_build_pci_devarg(const struct mtl_init_params* p, enum mtl_port port,
                                 char* out, size_t len) {
  uint32_t rl_burst_size = p->port_params[port].rl_burst_size;
  /* Keep the link up across the port stop of every TM commit: see the patch header. */
  const char* keep_link = bobi_pci_is_e810(p->port[port]) ? ",link_state_on_close=up" : "";

  if (rl_burst_size)
    snprintf(out, len, "%s,rl_burst_size=%u%s", p->port[port], rl_burst_size, keep_link);
  else
    snprintf(out, len, "%s%s", p->port[port], keep_link);
}
"""

if c.count(OLD) != 1:
    print("patch ice link up on close: ERROR -- dev_build_pci_devarg not found as expected (%d)" % c.count(OLD))
    sys.exit(1)
c = c.replace(OLD, NEW, 1)
open(F, "w").write(c)
print("patch ice link up on close: OK (E810 ports probed with link_state_on_close=up)")
