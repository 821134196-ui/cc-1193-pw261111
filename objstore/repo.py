"""Content-addressed object store with per-object version DAGs.

Model
-----
* ``oid``      stable object identity.  A ref ``REF:<oid>`` points at a version.
* ``content``  SHA-256 of the object bytes.  Bytes live at ``BLOB:<content>``
               and are never overwritten, so *every* revision stays retrievable.
* ``version``  immutable record ``(oid, content, parents, reason, meta)``,
               identified by ``sha256(canonical_json(payload))`` and stored at
               ``VER:<version>``.
* "newest" is *not* a timestamp.  A version is a head iff no other reachable
   version descends from it.  Failover therefore never depends on clock skew.

Because version ids are content-addressed and payloads are kept by content
hash, a version can always be re-hashed and checked: a relay that mutates
bytes is detected, not trusted.

Keys
----
``OBJ:`` is unused; the prefix table is:
  BLOB:<content>  REF:<oid>  VER:<hash>  SEQ:<content>  META:<name>
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

EMPTY_HASH = hashlib.sha256(b"").hexdigest()
# The empty payload is always considered live: it is the natural "absent"
# value and hashing it is the cheapest way to represent "no extra data".

BLOB = "BLOB:"
VER = "VER:"
REF = "REF:"
SEQ = "SEQ:"
META = "META:"


def canonical_json(data: Any) -> str:
    """Deterministic JSON used for ids and snapshots.

    ``ensure_ascii=False`` is deliberate: a relay that mangles non-ASCII
    characters changes the bytes and therefore the version id.
    """
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


class RepoError(RuntimeError):
    pass


class IntegrityError(RepoError):
    pass


class MissingBlobError(RepoError):
    pass


class MissingVersionError(RepoError):
    pass


class DanglingImportError(RepoError):
    pass


@dataclass(frozen=True)
class ObjectVer:
    oid: str
    content: str
    hash: str = ""
    parents: Tuple[str, ...] = ()
    reason: str = ""
    meta: Tuple[Tuple[str, str], ...] = ()

    def meta_dict(self) -> Dict[str, str]:
        return dict(self.meta)

    def payload(self) -> Dict[str, Any]:
        return {
            "oid": self.oid,
            "content": self.content,
            "parents": list(self.parents),
            "reason": self.reason,
            "meta": dict(self.meta),
        }


def _rehash(v: ObjectVer) -> ObjectVer:
    body = canonical_json(v.payload())
    return replace(v, hash=hashlib.sha256(body.encode("utf-8")).hexdigest())


def _ver_from_blob(b: Dict[str, Any]) -> ObjectVer:
    return ObjectVer(
        oid=b["oid"],
        content=b["content"],
        hash=b["hash"],
        parents=tuple(b.get("parents", ())),
        reason=b.get("reason", ""),
        meta=tuple(sorted(b.get("meta", {}).items())),
    )


def _blob_from_ver(v: ObjectVer) -> Dict[str, Any]:
    return {"oid": v.oid, "content": v.content, "hash": v.hash,
            "parents": list(v.parents), "reason": v.reason, "meta": dict(v.meta)}


# ---------------------------------------------------------------------------


@dataclass
class VerDiff:
    """What ``import_from`` changed in the receiving store."""

    versions: List[str] = field(default_factory=list)
    blobs: List[str] = field(default_factory=list)
    dup_versions: List[str] = field(default_factory=list)
    objects: List[str] = field(default_factory=list)
    quarantined: List[str] = field(default_factory=list)

    def summary(self) -> str:
        return (f"versions={len(self.versions)} blobs={len(self.blobs)} "
                f"dup={len(self.dup_versions)} quarantined={len(self.quarantined)}")


@dataclass
class ConflictReport:
    """Read-only comparison of two stores' histories for the same object."""

    oid: str
    head_a: Optional[str]
    head_b: Optional[str]
    relation: str                      # identical|a_ancestor|b_ancestor|diverged|one_missing
    common_versions: List[str] = field(default_factory=list)
    only_a: List[str] = field(default_factory=list)
    only_b: List[str] = field(default_factory=list)
    divergence_versions: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class GcPolicy:
    """Mark-and-sweep policy.

    ``dangerous=True`` deletes any blob that was not in the mark set, *without*
    a write barrier, so a blob written between marking and sweeping is deleted
    even though a version (possibly the new head) references it.  The safe
    path records the write sequence at marking time and refuses to collect
    anything written after that barrier, or still named by any version record.
    """

    dangerous: bool = False


# ---------------------------------------------------------------------------


class ObjStore:
    """One local object store."""

    def __init__(self, name: str = "store"):
        self.name = name
        self._store: Dict[str, Any] = {}
        self._seq = 0
        self._store[META + "SEQ"] = 0

    # -- raw access (used by tests/inspection) ---------------------------
    def raw(self) -> Dict[str, Any]:
        return self._store

    def has_blob(self, content: str) -> bool:
        return BLOB + content in self._store

    def blob(self, content: str) -> bytes:
        body = self._store.get(BLOB + content)
        if not isinstance(body, bytes):
            raise MissingBlobError(f"missing blob {content!r}")
        if hashlib.sha256(body).hexdigest() != content:
            raise IntegrityError(f"blob {content!r} does not hash to its id")
        return body

    def blob_size(self, content: str) -> int:
        return len(self.blob(content))

    # -- versions --------------------------------------------------------
    def version(self, h: str) -> ObjectVer:
        b = self._store.get(VER + h)
        if not isinstance(b, dict):
            raise MissingVersionError(f"missing version {h!r}")
        body = canonical_json({k: b[k] for k in ("oid", "content", "parents", "reason", "meta")})
        if hashlib.sha256(body.encode("utf-8")).hexdigest() != h:
            raise IntegrityError(f"version blob {h!r} is corrupted")
        return _ver_from_blob(b)

    def _store_version(self, v: ObjectVer) -> None:
        self._store[VER + v.hash] = _blob_from_ver(v)

    def version_hashes(self) -> List[str]:
        return sorted(k[len(VER):] for k in self._store if k.startswith(VER))

    # -- refs / epoch -----------------------------------------------------
    def ref(self, oid: str) -> Optional[str]:
        r = self._store.get(REF + oid)
        return r if isinstance(r, str) else None

    def set_ref(self, oid: str, h: Optional[str]) -> None:
        self._store[REF + oid] = h

    def refs(self) -> Dict[str, Optional[str]]:
        return {k[len(REF):]: v for k, v in self._store.items() if k.startswith(REF)}

    def epoch(self) -> int:
        return int(self._store.get(META + "EPOCH", 0))

    def set_epoch(self, n: int) -> None:
        self._store[META + "EPOCH"] = n

    def role(self) -> str:
        return self._store.get(META + "ROLE", "primary")

    def set_role(self, r: str) -> None:
        self._store[META + "ROLE"] = r

    def quarantine(self) -> List[str]:
        return list(self._store.get(META + "QUAR", []))

    def quarantine_add(self, h: str) -> None:
        q = self._store.setdefault(META + "QUAR", [])
        if h not in q:
            q.append(h)

    # -- writes ----------------------------------------------------------
    def commit(self, oid: str, data: bytes, *, reason: str = "",
               parents: Optional[Iterable[str]] = None,
               meta: Optional[Dict[str, str]] = None,
               advance_ref: bool = True) -> ObjectVer:
        """Write bytes for ``oid`` and record a new version.

        Explicit ``parents=None`` means "the current ref".  An explicit parent
        that is not in this store is refused: no invented ancestry.

        Every version records the store epoch it was accepted under in
        ``meta['epoch']``.  The receiving side of replication gates ref
        advancement on that epoch, which is why a late epoch-0 packet can be
        stored without disturbing epoch-1 history.
        """
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("data must be bytes")
        data = bytes(data)
        content = hashlib.sha256(data).hexdigest()
        if not self.has_blob(content):
            self._seq += 1
            self._store[BLOB + content] = data
            self._store[SEQ + content] = self._seq
            self._store[META + "SEQ"] = self._seq
        current = self.ref(oid)
        if parents is None:
            parents = [current] if current else []
        parents = tuple(parents)
        for p in parents:
            self.version(p)  # existence check
        fields = dict(meta or {})
        fields.setdefault("epoch", str(self.epoch()))
        v = _rehash(ObjectVer(oid=oid, content=content, parents=parents,
                              reason=reason, meta=tuple(sorted(fields.items()))))
        self._store_version(v)
        if advance_ref:
            self.set_ref(oid, v.hash)
        return v

    # -- history ---------------------------------------------------------
    def chain(self, head: str) -> List[str]:
        """Versions reachable from ``head`` in preorder (newest first)."""
        seen: List[str] = []
        stack = [head]
        while stack:
            h = stack.pop()
            if h in seen:
                continue
            try:
                v = self.version(h)
            except RepoError:
                continue
            seen.append(h)
            stack.extend(v.parents)
        return seen

    def ancestors(self, head: str) -> Set[str]:
        return set(self.chain(head))

    def heads(self, oid: str) -> List[str]:
        ref = self.ref(oid)
        if not ref:
            return []
        reach = self.ancestors(ref)
        non_heads: Set[str] = set()
        for h in reach:
            non_heads.update(self.version(h).parents)
        return sorted(reach - non_heads)

    def versions_for(self, oid: str) -> List[str]:
        """All version ids recorded for ``oid``, referenced or not."""
        out = []
        for k, b in self._store.items():
            if k.startswith(VER) and isinstance(b, dict) and b.get("oid") == oid:
                out.append(k[len(VER):])
        return sorted(out)

    def heads_of(self, oid: str) -> List[str]:
        """Heads of the object's whole DAG (not just the ref-reachable part)."""
        reach = set(self.versions_for(oid))
        if not reach:
            return []
        parents: Set[str] = set()
        for h in reach:
            parents.update(self.version(h).parents)
        return sorted(reach - parents)

    def is_ancestor(self, anc: str, desc: str) -> bool:
        return anc != desc and anc in self.ancestors(desc)

    def commits_since(self, oid: str, base: Optional[str]) -> List[str]:
        """Versions on ``oid``'s history that are not reachable from ``base``."""
        head = self.ref(oid)
        if not head:
            return []
        known = self.ancestors(base) if base else set()
        return [h for h in self.chain(head) if h not in known]

    # -- replication ------------------------------------------------------
    def export(self, oid: str, base: Optional[str]) -> Tuple[List[ObjectVer], Dict[str, bytes]]:
        """History and blobs needed by a peer that already has ``base``."""
        versions = [self.version(h) for h in self.commits_since(oid, base)]
        blobs = {v.content: self.blob(v.content) for v in versions}
        return versions, blobs

    def import_from(self, versions: Iterable[ObjectVer], blobs: Dict[str, bytes], *,
                    allow_dangling: bool = False) -> VerDiff:
        """Install versions and blobs; never rewrites a version.

        * Every version is re-hashed from its payload; a mismatch is refused.
        * Existing versions are skipped (idempotent re-import).
        * Parents missing after install are an error unless ``allow_dangling``;
          then the version is stored unlinked and reported.
        * No ref is moved.  The replication protocol decides whether an
        incoming version may become the head (it is the only layer that knows
        the intended head versus a late conflicting packet).
        """
        diff = VerDiff()
        for content, data in blobs.items():
            if not isinstance(data, (bytes, bytearray)):
                raise TypeError("blob contents must be bytes")
            data = bytes(data)
            if hashlib.sha256(data).hexdigest() != content:
                raise IntegrityError(f"blob {content!r} does not hash to its bytes")
            if not self.has_blob(content):
                self._seq += 1
                self._store[BLOB + content] = data
                self._store[SEQ + content] = self._seq
                self._store[META + "SEQ"] = self._seq
                diff.blobs.append(content)
        existing = set(self.version_hashes())
        incoming = []
        for v in versions:
            rv = _rehash(v)
            if rv.hash != v.hash:
                raise IntegrityError(f"version {v.hash!r} does not hash to its payload")
            if v.hash in existing:
                diff.dup_versions.append(v.hash)
                continue
            incoming.append(v)
        pending = list(incoming)
        installed: List[str] = []
        while pending:
            progressed = False
            for v in list(pending):
                if all(VER + p in self._store for p in v.parents):
                    self._store_version(v)
                    installed.append(v.hash)
                    pending.remove(v)
                    progressed = True
            if not progressed:
                if not allow_dangling:
                    raise DanglingImportError(
                        "unresolved parents for " + ", ".join(v.hash[:12] for v in pending))
                for v in pending:
                    self._store_version(v)
                    installed.append(v.hash)
                pending = []
        diff.versions = installed
        # Ref movement is *not* decided here: the import only knows where the
        # versions landed.  ``advance_heads`` is left to the caller (the
        # replication protocol), which knows which incoming version was the
        # intended head and can refuse to move the ref backwards.
        return diff


# ---------------------------------------------------------------------------


class Gc(ObjStore):
    """Mark-and-sweep blobs; versions are never collected here."""

    GCGEN = META + "GCGEN"
    GCMARK = META + "GCMARK"

    def sweep(self, policy: GcPolicy = GcPolicy(),
              between: Optional[Callable[[], None]] = None,
              retain_archived: bool = False) -> List[str]:
        """Collect unreferenced blobs.

        ``between`` runs after the mark set is taken and before deletion; the
        drills use it to model a write racing the sweep.

        Safe mode captures the write sequence at marking time.  A blob written
        at or after that barrier is never collected, even if the mark set
        missed it, so a concurrent write cannot be swept out from under a
        version that references it.
        """
        self._store.setdefault(self.GCGEN, 0)
        self._store[self.GCGEN] = int(self._store[self.GCGEN]) + 1
        mark_seq = int(self._store.get(META + "SEQ", 0))
        live = self._live_contents(retain_archived)
        self._store[self.GCMARK] = sorted(live)
        if between:
            between()
        victims = []
        for k in list(self._store):
            if not k.startswith(BLOB):
                continue
            content = k[len(BLOB):]
            if content in live:
                continue
            written = int(self._store.get(SEQ + content, 0))
            if not policy.dangerous:
                # Safe mode keeps a blob while any version record still names
                # it (archived history stays recoverable by id), and never
                # collects anything written after the marking barrier.
                if written > mark_seq:
                    continue
                if content in self._referenced_contents():
                    continue
            victims.append(k)
        for k in victims:
            del self._store[k]
            self._store.pop(SEQ + k[len(BLOB):], None)
        return [k[len(BLOB):] for k in victims]

    def _referenced_contents(self) -> Set[str]:
        out: Set[str] = set()
        for k, b in self._store.items():
            if k.startswith(VER) and isinstance(b, dict):
                out.add(b.get("content"))
        return out

    def _live_contents(self, retain_archived: bool) -> Set[str]:
        live: Set[str] = set()
        reachable: Set[str] = set()
        for oid, ref in self.refs().items():
            if ref:
                reachable.update(self.chain(ref))
        if retain_archived:
            reachable.update(self.version_hashes())
        for h in reachable:
            try:
                live.add(self.version(h).content)
            except RepoError:
                pass
        live.add(EMPTY_HASH)
        return live


# ---------------------------------------------------------------------------
# Reconciliation
# ---------------------------------------------------------------------------


def compare(a: ObjStore, b: ObjStore, oid: str) -> ConflictReport:
    """Compare the current histories of ``oid`` in two stores."""
    ha, hb = a.ref(oid), b.ref(oid)
    if not ha or not hb:
        return ConflictReport(oid, ha, hb, "one_missing")
    anc_a, anc_b = a.ancestors(ha) if ha else set(), b.ancestors(hb) if hb else set()
    common = sorted(anc_a & anc_b)
    only_a = sorted(anc_a - anc_b)
    only_b = sorted(anc_b - anc_a)
    if ha == hb:
        rel = "identical"
    elif ha in anc_b:
        rel = "a_ancestor"
    elif hb in anc_a:
        rel = "b_ancestor"
    else:
        rel = "diverged"
    # Divergence points: versions on exactly one side that are direct children
    # of a common version.  These are the two competing edits, not every
    # version that happens to sit on only one side.
    add_a = {h for h in only_a if any(p in common for p in a.version(h).parents)}
    add_b = {h for h in only_b if any(p in common for p in b.version(h).parents)}
    divergence = sorted(add_a | add_b)
    return ConflictReport(oid, ha, hb, rel, common, only_a, only_b, divergence)


@dataclass
class Resolution:
    """Outcome of resolving two histories without fabricating a merge.

    ``action`` is relative to the first store passed to ``reconcile``:

    none              nothing to do
    catch_up_current  first store is *behind*; pull second's extra versions
                      into it and fast-forward its ref (strict descendant)
    resync_other      second store is behind; bring it up to date
    blocked           diverged; a human must choose one head
    """

    oid: str
    action: str
    winner: Optional[str]
    loser: Optional[str]
    recoverable_versions: List[str]
    need_human: bool
    reason: str = ""


def reconcile(a: ObjStore, b: ObjStore, oid: str) -> Resolution:
    """Decide what can be done automatically.

    A merge version is *never* fabricated from opaque payloads: claiming
    ``parents=[head_a, head_b]`` would assert a content relationship that the
    bytes do not have.  Divergence is therefore always a human choice.
    """
    cmp = compare(a, b, oid)
    all_versions = sorted(set(cmp.common_versions) | set(cmp.only_a) | set(cmp.only_b))
    if cmp.relation == "one_missing":
        return Resolution(oid, "none", cmp.head_a or cmp.head_b, None, all_versions, False,
                          "only one store has the object")
    if cmp.relation == "identical":
        return Resolution(oid, "none", cmp.head_a, None, all_versions, False,
                          "identical heads")
    if cmp.relation == "a_ancestor":
        # a's head is an ancestor of b's head: a is behind.
        return Resolution(oid, "catch_up_current", cmp.head_b, cmp.head_a, all_versions, False,
                          "first store is behind second; fast-forward to second's head")
    if cmp.relation == "b_ancestor":
        return Resolution(oid, "resync_other", cmp.head_a, cmp.head_b, all_versions, False,
                          "second store is behind first; copy first's history to second")
    return Resolution(
        oid, "blocked", None, None, all_versions, True,
        "diverged heads with opaque payloads: no merge version may be fabricated; "
        "choose one head and retain both versions by id",
    )


def rollback_scope(store: ObjStore, oid: str, losing_head: str, winning_head: str) -> Dict[str, Any]:
    """Versions/blobs that become unreachable if ``losing_head`` is discarded."""
    lose = store.ancestors(losing_head) - store.ancestors(winning_head)
    blobs_to_reclaim: List[str] = []
    bytes_reclaimable = 0
    still_used = {store.version(h).content for h in store.ancestors(winning_head)}
    for h in lose:
        c = store.version(h).content
        if c not in still_used and store.has_blob(c):
            blobs_to_reclaim.append(c)
            bytes_reclaimable += store.blob_size(c)
    return {
        "versions_to_discard": sorted(lose),
        "blobs_reclaimable": blobs_to_reclaim,
        "bytes_reclaimable": bytes_reclaimable,
    }


def rollback_options(store: ObjStore, oid: str, head_a: str, head_b: str) -> Dict[str, Dict[str, Any]]:
    """Both sides of a human decision, each expressed as an exact rollback scope.

    ``keep_a`` abandons ``head_b`` and its exclusive ancestors; ``keep_b``
    does the mirror.  Neither deletes anything at decision time — this only
    states what *would* leave the current view.
    """
    return {
        "keep_a": rollback_scope(store, oid, head_b, head_a),
        "keep_b": rollback_scope(store, oid, head_a, head_b),
    }
