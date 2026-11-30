"""Invariant tests for the store and replication protocol."""

from __future__ import annotations

import unittest

from objstore import (
    DanglingImportError,
    Gc,
    GcPolicy,
    IntegrityError,
    ObjStore,
    canonical_json,
    compare,
    reconcile,
    rollback_scope,
)
from objstore.protocol import (
    CONSERVATIVE,
    FORK,
    Cluster,
    Packet,
    absorb_automatic,
    assess_return,
    install,
    naive_overwrite,
)


def short(h):
    return (h or "-")[:10]


class StoreTests(unittest.TestCase):
    def test_version_id_is_hash_of_payload(self):
        s = ObjStore()
        v = s.commit("doc", b"hello", reason="r")
        body = canonical_json(v.payload())
        import hashlib

        self.assertEqual(v.hash, hashlib.sha256(body.encode("utf-8")).hexdigest())
        self.assertEqual(s.version(v.hash).hash, v.hash)

    def test_every_revision_remains_readable(self):
        s = ObjStore()
        a = s.commit("doc", b"v1")
        b = s.commit("doc", b"v2")
        self.assertEqual(s.blob(a.content), b"v1")
        self.assertEqual(s.blob(b.content), b"v2")
        self.assertEqual(s.ref("doc"), b.hash)

    def test_unknown_parent_refused(self):
        s = ObjStore()
        s.commit("doc", b"v1")
        with self.assertRaises(Exception):
            s.commit("doc", b"v2", parents=["deadbeef" * 8])

    def test_corrupt_blob_detected_on_read(self):
        s = ObjStore()
        v = s.commit("doc", b"payload")
        s.raw()["BLOB:" + v.content] = b"tampered"
        with self.assertRaises(IntegrityError):
            s.blob(v.content)

    def test_heads_not_timestamps(self):
        s = ObjStore()
        a = s.commit("doc", b"a")
        b = s.commit("doc", b"b")
        c = s.commit("doc", b"c", parents=[a.hash], advance_ref=False)  # sibling
        self.assertEqual(s.heads("doc"), [b.hash])
        self.assertEqual(s.heads_of("doc"), sorted([b.hash, c.hash]))
        self.assertEqual(compare(s, s, "doc").relation, "identical")


class ReplicationTests(unittest.TestCase):
    def _base(self):
        c = Cluster()
        c.commit(b"one")
        c.replicate()
        c.commit(b"two")
        c.replicate()
        return c

    def test_import_is_idempotent_and_hash_checked(self):
        c = self._base()
        before = len(c.replica.version_hashes())
        pkt = Packet("px", "doc", 0, [c.primary.version(c.primary.ref("doc"))],
                     {})
        rec = install(c.replica, pkt)
        self.assertTrue(rec.ok)
        self.assertEqual(len(c.replica.version_hashes()), before)
        self.assertEqual(rec.diff.dup_versions, [pkt.versions[0].hash])

    def test_mutating_relay_detected(self):
        c = self._base()
        v = c.primary.version(c.primary.ref("doc"))
        forged = type(v)(oid=v.oid, content=v.content, hash=v.hash,
                         parents=v.parents, reason="tampered", meta=v.meta)
        rec = install(c.replica, Packet("px", "doc", 0, [forged], {}))
        self.assertFalse(rec.ok)
        self.assertIn("does not hash", rec.error)

    def test_dropped_packet_blocks_later_ones(self):
        c = Cluster()
        c.commit(b"a")
        p1 = c.packets[-1]
        c.commit(b"b")  # p2 depends on p1
        c.replicate(stop_on_error=False)
        self.assertTrue(all(p.delivered for p in c.packets))
        # Now drop p1 and replicate only p2: must be refused, not spliced.
        c2 = Cluster()
        c2.commit(b"a")
        c2.commit(b"b")
        p1, p2 = c2.packets
        rec = install(c2.replica, p2)
        self.assertFalse(rec.ok)
        self.assertEqual(rec.action, "refused")
        self.assertEqual(c2.replica.ref("doc"), None)

    def test_late_packet_fast_forwards_ancestor(self):
        c = self._base()
        c.commit(b"three")
        tok = c.take_over(CONSERVATIVE)
        rec = tok.receive(c.packets[-1])
        self.assertEqual(rec.action, "fast_forward")
        self.assertEqual(c.replica.ref("doc"), c.packets[-1].head)

    def test_late_packet_quarantined_when_sibling(self):
        c = self._base()
        c.commit(b"declared")
        pkt = c.packets[-1]
        tok = c.take_over(FORK)
        tok.request(b"outage")
        head_before = c.replica.ref("doc")
        rec = tok.receive(pkt)
        self.assertEqual(rec.action, "quarantined")
        self.assertEqual(c.replica.ref("doc"), head_before)
        # The quarantined version is still fully recoverable by id.
        self.assertIn(pkt.head, c.replica.quarantine())
        self.assertEqual(c.replica.blob(c.replica.version(pkt.head).content), b"declared")

    def test_stale_epoch_request_rejected(self):
        c = self._base()
        tok = c.take_over(FORK)
        ack = tok.request(b"old", token_epoch=tok.epoch - 1)
        self.assertEqual(ack.status, "rejected")
        self.assertIn("stale", ack.reason)

    def test_conservative_rejects_without_fork(self):
        c = self._base()
        tok = c.take_over(CONSERVATIVE)
        ack = tok.request(b"write")
        self.assertEqual(ack.status, "rejected")
        self.assertEqual(c.replica.heads_of("doc"), [c.replica.ref("doc")])

    def test_divergence_requires_human(self):
        c = self._base()
        c.commit(b"declared")          # written, not replicated
        pkt = c.packets[-1]
        tok = c.take_over(FORK)
        tok.request(b"outage")
        tok.receive(pkt)              # sibling of the outage write: quarantined
        c.fail_back()
        res = assess_return(c)
        self.assertEqual(res.action, "blocked")
        self.assertTrue(res.need_human)
        self.assertIsNone(absorb_automatic(c))

    def test_linear_takeover_is_auto_resolved(self):
        c = self._base()
        tok = c.take_over(FORK)       # nothing in flight, so the write extends
        tok.request(b"outage")
        c.fail_back()
        res = assess_return(c)        # replica head descends from primary head
        self.assertEqual(res.action, "resync_other")
        self.assertFalse(res.need_human)

    def test_naive_overwrite_keeps_bytes_recoverable(self):
        c = self._base()
        tok = c.take_over(FORK)
        tok.request(b"outage-write")
        c.fail_back()
        head = c.replica.ref("doc")
        dmg = naive_overwrite(c)
        self.assertEqual(c.replica.ref("doc"), dmg["forced_ref"])
        # The overwritten version is out of view but its bytes remain.
        self.assertIn(head, dmg["rollback_scope"]["versions_to_discard"])
        self.assertEqual(c.replica.blob(c.replica.version(head).content), b"outage-write")
        # head is no longer reachable from the ref (the ref moved back to its parent)
        self.assertNotIn(head, c.replica.ancestors(c.replica.ref("doc")))
        self.assertIn(dmg["forced_ref"], c.replica.ancestors(head))

    def test_naive_overwrite_refuses_to_splice_unknown_head(self):
        c = self._base()
        tok = c.take_over(FORK)
        tok.request(b"outage-write")
        c.fail_back()
        # Forge a ref on the returning store pointing at nothing local.
        c.primary.set_ref("doc", "deadbeef" * 8)
        dmg = naive_overwrite(c)
        self.assertIsNotNone(dmg["error"])
        self.assertNotEqual(c.replica.ref("doc"), "deadbeef" * 8)

    def test_unicode_mangling_changes_version_id(self):
        s = ObjStore()
        v = s.commit("doc", b"A", reason="备注:中文")
        source = s.version(v.hash)
        text = canonical_json(source.payload())
        # A relay that escapes non-ASCII produces different bytes ...
        mangled_text = text.replace("备注:中文", "\\u5907\\u6ce8:\\u4e2d\\u6587")
        self.assertNotEqual(mangled_text, text)
        import hashlib

        # ... and therefore a different version id for the same logical edit.
        self.assertNotEqual(hashlib.sha256(mangled_text.encode("utf-8")).hexdigest(),
                            source.hash)
        self.assertIn("备注", text)  # the canonical form keeps UTF-8

    def test_catch_up_is_fast_forward_not_rewrite(self):
        c = self._base()
        tok = c.take_over(FORK)
        tok.request(b"outage")
        c.fail_back()
        # Pretend the returning store never saw the new epoch: it is behind.
        res = reconcile(c.replica, c.primary, "doc")
        self.assertIn(res.action, ("resync_other", "blocked"))


class GcTests(unittest.TestCase):
    def test_safe_sweep_keeps_referenced_and_new_blobs(self):
        s = Gc()
        live = s.commit("doc", b"live")
        orphan = s.commit("doc", b"orphan")
        s.set_ref("doc", live.hash)
        # The orphan version record still names its content: archived, kept.
        self.assertEqual(s.sweep(), [])
        self.assertTrue(s.has_blob(orphan.content))
        # Drop the version record as well; now the blob is garbage.
        del s.raw()["VER:" + orphan.hash]
        victims = s.sweep()
        self.assertEqual(len(victims), 1)
        self.assertFalse(s.has_blob(orphan.content))
        self.assertTrue(s.has_blob(live.content))

    def test_safe_sweep_barrier_protects_concurrent_write(self):
        s = Gc()
        first = s.commit("doc", b"first")

        def concurrent():
            s.commit("doc", b"raced")

        s.sweep(between=concurrent)
        head = s.ref("doc")
        self.assertTrue(s.has_blob(s.version(head).content))

    def test_dangerous_sweep_can_eat_a_concurrent_write(self):
        s = Gc()
        s.commit("doc", b"first")
        leaked = []

        def concurrent():
            v = s.commit("doc", b"raced")
            leaked.append(v.content)

        s.sweep(GcPolicy(dangerous=True), between=concurrent)
        self.assertFalse(s.has_blob(leaked[0]))


if __name__ == "__main__":
    unittest.main()
