"""Drill determinism + expected outcome tables."""

from __future__ import annotations

import unittest

from objstore.drills import DRILLS, run_all
from objstore.protocol import MODES


class DrillTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.results = run_all()

    def test_all_drills_integritous(self):
        for drill, modes in self.results.items():
            for mode, r in modes.items():
                self.assertTrue(r.integrity_ok, f"{drill}/{mode}: {r.notes}")

    def test_declared_write_recovers_by_id_under_both_modes(self):
        # Both modes keep every version; the difference is whether the declared
        # write is *current*, not whether its bytes survive.
        for mode in MODES:
            r = self.results["declared-but-unreplicated"][mode]
            self.assertEqual(r.notes, [])
            self.assertEqual(len(r.recoverable), len(set(r.recoverable)))
            # every recovered version has bytes; _check_integrity already ran
            self.assertTrue(r.integrity_ok)
        # conservative ended up ahead of the old store and auto-resynced it
        c = self.results["declared-but-unreplicated"]["conservative"]
        self.assertEqual(c.human_conflicts, [])
        self.assertEqual(c.heads["current"], c.heads["other"])

    def test_conservative_never_needs_human(self):
        # Conservative mode never forks history.  The overwrite drill applies
        # the naive handback on top of *either* mode, so skip that drill here.
        for drill, modes in self.results.items():
            if drill == "takeover-then-overwrite":
                continue
            self.assertEqual(modes["conservative"].human_conflicts, [],
                             f"{drill}: conservative should not fork")

    def test_fork_divergence_always_flagged(self):
        r = self.results["declared-but-unreplicated"]["fork"]
        self.assertTrue(r.human_conflicts)
        self.assertEqual(r.heads["current"] != r.heads["other"], True)

    def test_stale_epoch_never_resurrects_old_head(self):
        for mode in MODES:
            r = self.results["stale-epoch-late-ack"][mode]
            self.assertNotEqual(r.heads["current"], r.heads["other"]) \
                if mode == "fork" else None
            # under conservative the late packet is on the same chain
            if mode == "conservative":
                self.assertEqual(r.heads["current"], r.heads["other"])

    def test_overwrite_reports_exact_rollback_scope(self):
        for mode in MODES:
            r = self.results["takeover-then-overwrite"][mode]
            self.assertTrue(r.lost_from_view)
            self.assertEqual(len(r.rollback["versions_to_discard"]),
                             len(r.lost_from_view))

    def test_runs_are_deterministic(self):
        again = run_all()
        for drill in DRILLS:
            for mode in MODES:
                a = self.results[drill][mode]
                b = again[drill][mode]
                self.assertEqual([s.observed for s in a.steps],
                                 [s.observed for s in b.steps])
                self.assertEqual(a.heads, b.heads)


if __name__ == "__main__":
    unittest.main()
