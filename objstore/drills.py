"""Three drills, each run under both failover policies.

All drills are deterministic in-process runs.  A crash is modelled by leaving
a replication packet un-delivered; there is no simulated wall clock, and
"newest" is decided only by the version DAG.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .protocol import (
    MODES,
    Cluster,
    absorb_automatic,
    assess_return,
    naive_overwrite,
)
from .repo import ObjStore, rollback_options


@dataclass
class Step:
    n: str
    what: str
    observed: str


@dataclass
class DrillResult:
    drill: str
    mode: str
    steps: List[Step] = field(default_factory=list)
    recoverable: List[str] = field(default_factory=list)
    heads: Dict[str, Optional[str]] = field(default_factory=dict)
    human_conflicts: List[str] = field(default_factory=list)
    rollback: Dict[str, object] = field(default_factory=dict)
    lost_from_view: List[str] = field(default_factory=list)
    integrity_ok: bool = True
    notes: List[str] = field(default_factory=list)

    def step(self, n: str, what: str, observed: str) -> None:
        self.steps.append(Step(n, what, observed))

    @property
    def ok(self) -> bool:
        return self.integrity_ok and not self.notes


def _initial(c: Cluster) -> None:
    c.commit(b"base-v1", "initial import")
    c.replicate()
    c.commit(b"base-v2", "steady state")
    c.replicate()


def _versions(*stores: ObjStore) -> List[str]:
    return sorted({h for s in stores for h in s.version_hashes()})


def _check_integrity(r: DrillResult, stores: List[ObjStore]) -> None:
    for s in stores:
        for h in s.version_hashes():
            try:
                s.blob(s.version(h).content)
            except Exception as exc:  # noqa: BLE001 - record, do not abort
                r.integrity_ok = False
                r.notes.append(f"{s.name}: version {h[:10]} lost its bytes ({exc})")


# ---------------------------------------------------------------------------


def drill_declared_unreplicated(mode: str) -> DrillResult:
    """A write is declared (acked) but its replication packet is lost, then the
    primary dies before the packet can be re-sent.  The replica promotes, and
    the old primary returns after the outage."""
    c = Cluster()
    r = DrillResult("declared-but-unreplicated", mode)
    _initial(c)
    ack = c.commit(b"declared-v3", "acked, replication pending")
    r.step("1", "commit declared-v3", str(ack))
    pkt = c.packets[-1]
    r.step("2", "crash before replication", pkt.describe())

    tok = c.take_over(mode)
    r.step("3", "takeover",
           f"epoch {tok.epoch}, mode {mode}, gate={'closed' if tok.gated else 'open'}")
    w = tok.request(b"outage-write", "written during outage")
    r.step("4", "outage write", str(w))
    if tok.gated:
        # The conservative path deliberately holds writes until the operator
        # says the in-flight state has been accounted for.  Delivery happens
        # *before* the gate opens: a write accepted after the late packet
        # would legitimately fork, in either mode.
        r.step("4b", "late packet arrives while gated", tok.receive(pkt).describe())
        tok.lift_gate("in-flight packets accounted for")
        r.step("4c", "gate lifted, write", str(tok.request(
            b"accepted-v4", "accepted once the gate is lifted")))
    else:
        r.step("4b", "late packet arrives", tok.receive(pkt).describe())
    r.step("5", "replication caught up",
           "new primary can reproduce the pre-outage head: "
           + ("it is an ancestor of the new head" if tok.store.ref(c.oid) and pkt.head
              and tok.store.is_ancestor(pkt.head, tok.store.ref(c.oid))
              else "requiring human choice"))
    c.fail_back()
    res = assess_return(c)
    r.step("6", "old primary returns", f"{res.action}: {res.reason}")
    r.heads = {"current": c.current.ref(c.oid), "other": c.other.ref(c.oid)}
    if res.need_human:
        r.human_conflicts.append(res.reason)
        if r.heads["current"] and r.heads["other"]:
            r.rollback = {"options": rollback_options(
                c.current, c.oid, r.heads["current"], r.heads["other"])}
    else:
        # Automatic healing: bring the returning store up to the live head.
        healed = absorb_automatic(c)
        r.step("7", "automatic heal", healed.summary() if healed else "nothing to move")
        r.heads = {"current": c.current.ref(c.oid), "other": c.other.ref(c.oid)}
    r.recoverable = _versions(c.primary, c.replica)
    for s in (c.current, c.other):
        head = s.ref(c.oid)
        reach = set(s.ancestors(head)) if head else set()
        for h in r.recoverable:
            if h in set(s.version_hashes()) and h not in reach:
                r.lost_from_view.append(h)
    r.lost_from_view = sorted(set(r.lost_from_view))
    _check_integrity(r, [c.primary, c.replica])
    return r


def drill_takeover_overwrite(mode: str) -> DrillResult:
    """Takeover succeeds; the returning primary's head is force-pushed onto the
    live primary, overwriting writes accepted during the outage."""
    c = Cluster()
    r = DrillResult("takeover-then-overwrite", mode)
    _initial(c)
    tok = c.take_over(mode)
    r.step("1", "takeover", f"epoch {tok.epoch}, mode {mode}")
    w = tok.request(b"outage-write", "written during outage")
    r.step("2", "outage write", str(w))
    if tok.gated:
        tok.lift_gate("operator resumed writes")
        w2 = tok.request(b"outage-write-2", "after gate lifted")
        r.step("2b", "write after gate lift", str(w2))
    c.fail_back()
    res = assess_return(c)
    r.step("3", "old primary returns", f"{res.action}: {res.reason}")
    r.recoverable = _versions(c.primary, c.replica)
    pre = c.current.ref(c.oid)
    dmg = naive_overwrite(c)
    r.step("4", "naive overwrite applied",
           f"current ref {str(pre)[:10]} -> {str(dmg['forced_ref'])[:10]}")
    r.rollback = dmg["rollback_scope"] or {}
    r.heads = {"current": c.current.ref(c.oid), "other": c.other.ref(c.oid)}
    post = c.current.ref(c.oid)
    reach = set(c.current.ancestors(post)) if post else set()
    r.lost_from_view = [h for h in r.recoverable if h not in reach]
    # The overwritten head is gone from the view but recoverable by id; the
    # human decision is exactly "re-adopt the stored version, or accept this
    # rollback scope".
    if r.rollback.get("versions_to_discard"):
        r.human_conflicts.append(
            "overwritten head left the ref view but is still stored: "
            "re-adopt by id, or accept the rollback scope")
    _check_integrity(r, [c.primary, c.replica])
    return r


def drill_stale_epoch(mode: str) -> DrillResult:
    """The old side's late receipt (a replication packet) and a client request
    still bearing the pre-takeover epoch both arrive after takeover.  The
    request must be refused; the packet must not resurrect the lower head.

    Identical input order in both modes; only the acceptance policy differs.
    """
    c = Cluster()
    r = DrillResult("stale-epoch-late-ack", mode)
    _initial(c)
    ack = c.commit(b"pre-outage-v3", "declared before outage")
    r.step("1", "pre-outage commit", str(ack))
    stale = c.packets[-1]
    tok = c.take_over(mode)
    r.step("2", "takeover", f"epoch {tok.epoch}, gate={'closed' if tok.gated else 'open'}")
    r.step("3", "stale client request",
           str(tok.request(b"old-client-write", "old token", token_epoch=tok.epoch - 1)))
    if tok.gated:
        # Conservative: the late receipt lands while writes are still refused,
        # so it is absorbed as a plain fast-forward.
        r.step("4", "late receipt while gated", tok.receive(stale).describe())
        tok.lift_gate("late receipt absorbed")
        r.step("5", "gate lifted, write", str(tok.request(
            b"new-era-write", "accepted once the gate is lifted")))
    else:
        r.step("4", "new-era write", str(tok.request(
            b"new-era-write", "written after takeover")))
        r.step("5", "late receipt", tok.receive(stale).describe())
    c.fail_back()
    res = assess_return(c)
    r.step("6", "reconcile", f"{res.action}: {res.reason}")
    r.heads = {"current": c.current.ref(c.oid), "other": c.other.ref(c.oid)}
    if res.need_human:
        r.human_conflicts.append(res.reason)
        if r.heads["current"] and r.heads["other"]:
            r.rollback = {"options": rollback_options(
                c.current, c.oid, r.heads["current"], r.heads["other"])}
    else:
        healed = absorb_automatic(c)
        r.step("7", "automatic heal", healed.summary() if healed else "nothing to move")
        r.heads = {"current": c.current.ref(c.oid), "other": c.other.ref(c.oid)}
    r.recoverable = _versions(c.primary, c.replica)
    _check_integrity(r, [c.primary, c.replica])
    return r


DRILLS = {
    "declared-but-unreplicated": drill_declared_unreplicated,
    "takeover-then-overwrite": drill_takeover_overwrite,
    "stale-epoch-late-ack": drill_stale_epoch,
}


def run_all() -> Dict[str, Dict[str, DrillResult]]:
    return {name: {m: fn(m) for m in MODES} for name, fn in DRILLS.items()}
