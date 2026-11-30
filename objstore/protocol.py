"""Replication and failover protocol between a primary and an async replica.

Vocabulary used by the drills
-----------------------------
**declared**    the primary durably wrote a version and acked the client, but
                the replication packet has not reached the replica.  The ack
                proves existence, not replication.
**takeover**    the replica promotes itself and records a new epoch.  Requests
                carrying an older epoch token are stale and refused.
**late packet** a replication batch written before takeover arrives after it.
                Its versions are installed; its head is fast-forwarded only
                if it is a strict descendant of the current head.  Otherwise
                it is quarantined: stored and recoverable by id, but not made
                current, because adopting it would overwrite newer history.
**overwrite**   a naive handback that forces the returning store's head onto
                the live primary's ref, dropping out-of-view versions.

"Newest" is always decided by the version DAG (a head has no descendants),
never by wall-clock time, so clock skew cannot reorder anything.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .repo import (
    ConflictReport,
    DanglingImportError,
    ObjStore,
    ObjectVer,
    RepoError,
    Resolution,
    VerDiff,
    compare,
    reconcile,
    rollback_scope,
)

CONSERVATIVE = "conservative"
FORK = "fork"
MODES = (CONSERVATIVE, FORK)


@dataclass
class Ack:
    rid: str
    status: str                       # accepted | rejected | queued
    reason: str = ""
    version: Optional[str] = None
    declared: bool = False            # acked but not yet replicated
    epoch: int = 0

    def __str__(self) -> str:
        v = (self.version or "----------")[:10]
        return (f"{self.rid} {self.status:<9} v={v} "
                f"{'declared' if self.declared else 'replicated'} ({self.reason})")


@dataclass
class Packet:
    """One replication batch for one object, written under one epoch."""

    pid: str
    oid: str
    epoch: int
    versions: List[ObjectVer] = field(default_factory=list)
    blobs: Dict[str, bytes] = field(default_factory=dict)
    delivered: bool = False
    failed: Optional[str] = None

    @property
    def head(self) -> Optional[str]:
        return self.versions[-1].hash if self.versions else None

    @property
    def in_flight(self) -> bool:
        return not self.delivered and self.failed is None

    def describe(self) -> str:
        state = ("delivered" if self.delivered
                 else ("failed: " + self.failed if self.failed else "in-flight"))
        return (f"{self.pid} epoch={self.epoch} v={[(v.hash or '')[:10] for v in self.versions]} "
                f"{state}")


@dataclass
class Receipt:
    """Outcome of handing a packet to the store that should accept it."""

    packet: Packet
    action: str                       # fast_forward|contained|quarantined|refused
    diff: Optional[VerDiff] = None
    error: Optional[str] = None
    quarantined_head: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.error is None

    def describe(self) -> str:
        if not self.ok:
            return f"{self.packet.pid} REFUSED: {self.error}"
        d = self.diff
        q = f" quarantined={self.quarantined_head[:10]}" if self.quarantined_head else ""
        return (f"{self.packet.pid} {self.action} "
                f"installed={[(h or '')[:10] for h in d.versions]} "
                f"dup={[(h or '')[:10] for h in d.dup_versions]}{q}")


class Cluster:
    """Primary + async replica with explicit in-flight replication state."""

    def __init__(self, oid: str = "doc"):
        self.oid = oid
        self.primary = ObjStore("primary")
        self.replica = ObjStore("replica")
        self.primary.set_role("primary")
        self.replica.set_role("replica")
        self.primary.set_epoch(0)
        self.replica.set_epoch(0)
        self.packets: List[Packet] = []
        self.acks: List[Ack] = []
        self._rid = 0
        self._pid = 0
        self.takeover: Optional["Takeover"] = None

    # -- naming -----------------------------------------------------------
    def _next_rid(self) -> str:
        self._rid += 1
        return f"r{self._rid:02d}"

    def _next_pid(self) -> str:
        self._pid += 1
        return f"p{self._pid:02d}"

    # -- client path ------------------------------------------------------
    def commit(self, data: bytes, reason: str = "", *, oid: Optional[str] = None) -> Ack:
        """Write on the primary and ack the client (a *declared* write).

        The returned Ack says ``declared=True``: the write exists and the
        client was told so, but the replication packet has not been delivered.
        """
        oid = oid or self.oid
        rid = self._next_rid()
        if self.primary.role() != "primary":
            return Ack(rid, "rejected", "store is not primary")
        v = self.primary.commit(oid, data, reason=reason)
        pkt = Packet(self._next_pid(), oid, self.primary.epoch(), [v],
                     {v.content: data})
        self.packets.append(pkt)
        a = Ack(rid, "accepted", "declared, replication pending", v.hash,
                declared=True, epoch=self.primary.epoch())
        self.acks.append(a)
        return a

    # -- replication ------------------------------------------------------
    def replicate(self, *, stop_on_error: bool = True) -> List[Receipt]:
        receipts: List[Receipt] = []
        for pkt in self.packets:
            if not pkt.in_flight:
                continue
            rec = install(self.replica, pkt)
            receipts.append(rec)
            if not rec.ok:
                if stop_on_error:
                    break
                continue
            pkt.delivered = True
            for a in self.acks:
                if a.version and any(a.version == v.hash for v in pkt.versions):
                    a.declared = False
        return receipts

    def pending(self) -> List[Packet]:
        return [p for p in self.packets if p.in_flight]

    def lost(self) -> List[Packet]:
        return [p for p in self.packets if p.failed is not None]

    # -- failover ---------------------------------------------------------
    def take_over(self, mode: str) -> "Takeover":
        if mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        self.replica.set_role("primary")
        self.replica.set_epoch(self.replica.epoch() + 1)
        self.takeover = Takeover(self, mode)
        return self.takeover

    def fail_back(self) -> None:
        """The old primary returns and is demoted to a replica."""
        self.primary.set_role("replica")
        self.primary.set_epoch(max(self.primary.epoch(), self.replica.epoch()))

    @property
    def current(self) -> ObjStore:
        return self.replica if self.replica.role() == "primary" else self.primary

    @property
    def other(self) -> ObjStore:
        return self.primary if self.current is self.replica else self.replica


def install(store: ObjStore, pkt: Packet) -> Receipt:
    """Install a packet's versions and decide what its head may do to the ref.

    * head is a strict descendant of the current ref -> fast-forward
    * head is already contained in the current history     -> contained
    * otherwise (sibling / ancestor)                        -> quarantined
    """
    try:
        diff = store.import_from(pkt.versions, pkt.blobs)
    except DanglingImportError as exc:
        pkt.failed = str(exc)
        return Receipt(pkt, "refused", None, str(exc))
    except RepoError as exc:
        pkt.failed = str(exc)
        return Receipt(pkt, "refused", None, str(exc))
    head = pkt.head
    if head is None:
        pkt.failed = "empty packet"
        return Receipt(pkt, "refused", diff, "empty packet")
    cur = store.ref(pkt.oid)
    if cur is None:
        store.set_ref(pkt.oid, head)
        return Receipt(pkt, "fast_forward", diff)
    if cur == head or store.is_ancestor(head, cur):
        return Receipt(pkt, "contained", diff)
    if store.is_ancestor(cur, head):
        store.set_ref(pkt.oid, head)
        return Receipt(pkt, "fast_forward", diff)
    store.quarantine_add(head)
    return Receipt(pkt, "quarantined", diff, quarantined_head=head)


class Takeover:
    """The window between promotion and the old primary's return.

    Conservative mode starts *gated*: every client write is refused until an
    operator lifts the gate after the outstanding replication state has been
    accounted for.  Fork mode is open and records its writes as a fork.
    """

    def __init__(self, cluster: Cluster, mode: str):
        self.cluster = cluster
        self.mode = mode
        self.epoch = cluster.replica.epoch()
        self.gated = mode == CONSERVATIVE
        self.rejected: List[Ack] = []
        self.accepted: List[Ack] = []

    @property
    def store(self) -> ObjStore:
        return self.cluster.replica

    def lift_gate(self, note: str = "") -> None:
        """Operator: outstanding pre-outage packets have been accounted for."""
        self.gated = False
        self._gate_note = note

    def request(self, data: bytes, reason: str = "", *,
                token_epoch: Optional[int] = None) -> Ack:
        rid = self.cluster._next_rid()
        if token_epoch is not None and token_epoch < self.epoch:
            a = Ack(rid, "rejected", f"stale token epoch={token_epoch} < {self.epoch}",
                    epoch=self.epoch)
            self.rejected.append(a)
            return a
        if self.gated:
            a = Ack(rid, "rejected",
                    "unreconciled: refusing the write rather than forking history",
                    epoch=self.epoch)
            self.rejected.append(a)
            return a
        v = self.store.commit(self.cluster.oid, data, reason=reason)
        a = Ack(rid, "accepted",
                f"accepted under epoch {self.epoch}; parent={(v.parents[0] if v.parents else '-')[:10]}",
                v.hash, epoch=self.epoch)
        self.accepted.append(a)
        return a

    def receive(self, pkt: Packet) -> Receipt:
        """A packet written before takeover (any epoch) arrives now."""
        rec = install(self.store, pkt)
        if rec.ok:
            pkt.delivered = True
        return rec

    def inspect(self) -> ConflictReport:
        return compare(self.store, self.cluster.primary, self.cluster.oid)


# ---------------------------------------------------------------------------
# Return of the old primary
# ---------------------------------------------------------------------------


def assess_return(cluster: Cluster) -> Resolution:
    """Auto-resolvable?  Divergence always needs a human."""
    return reconcile(cluster.current, cluster.other, cluster.oid)


def absorb_automatic(cluster: Cluster) -> Optional[VerDiff]:
    """Apply the automatic part of ``assess_return``.

    * other behind  -> pull current's extra versions into other
    * current behind -> pull other's extra versions into current (they are
      strict descendants, so no history is rewritten)
    * diverged       -> do nothing; a human must choose
    """
    res = assess_return(cluster)
    oid = cluster.oid
    if res.action == "catch_up_current":
        # current is behind other: pull other's extra versions into current
        return pull_from(cluster.current, cluster.other, oid)
    if res.action == "resync_other":
        # other is behind current: bring the returning store up to date
        return pull_from(cluster.other, cluster.current, oid)
    return None


def naive_overwrite(cluster: Cluster) -> Dict[str, object]:
    """Anti-pattern: force the returning store's head onto the live primary.

    Versions accepted during the outage stay stored and recoverable by id,
    but disappear from the ref view; every reader now sees the old history.

    The forced head must already exist in the live store.  If it does not, the
    move is refused rather than creating a dangling ref, because splicing a
    ref onto a version we do not hold is exactly the "join two incompatible
    histories" failure this design forbids.
    """
    live, back = cluster.current, cluster.other
    old_head = back.ref(cluster.oid)
    new_head = live.ref(cluster.oid)
    if old_head:
        # Make the returning store's history locally resolvable before moving
        # the ref.  Only existing versions are pulled; a missing blob is an
        # error, never a synthetic parent link.
        pull_from(live, back, cluster.oid)
        if old_head not in set(live.version_hashes()):
            return {"forced_ref": None, "overwritten_head": new_head, "rollback_scope": None,
                    "error": "returning head could not be resolved locally; splice refused"}
    scope = (rollback_scope(live, cluster.oid, new_head, old_head)
             if new_head and old_head else None)
    if old_head:
        live.set_ref(cluster.oid, old_head)
    return {"forced_ref": old_head, "overwritten_head": new_head, "rollback_scope": scope,
            "error": None}


def pull_from(target: ObjStore, source: ObjStore, oid: str, base: Optional[str] = None) -> VerDiff:
    """Replicate everything ``target`` lacks from ``source`` (full resync)."""
    versions, blobs = source.export(oid, base)
    diff = target.import_from(versions, blobs)
    src_head = source.ref(oid)
    if src_head and (target.ref(oid) is None or target.is_ancestor(target.ref(oid), src_head)):
        target.set_ref(oid, src_head)
    return diff
