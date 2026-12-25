------------------------------ MODULE SyncCore ------------------------------
(*
  Formal specification of insync-alt (syncd) 3-way reconciliation, executor
  action execution, swap-cycle rollback, backup and download mode guarantees,
  selective unsync protection, conflict policies, and crash recovery.

  Set GuardLocalMutations = FALSE to reproduce the unguarded concurrent local
  edit/create races in executor.go prior to the formal-verification fixes;
  set GuardLocalMutations = TRUE to verify that pre-mutation local checks
  eliminate silent local data loss across all interleavings.
*)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Paths,               \* e.g. {"p1", "p2"}
    MaxVer,              \* bound on distinct file content versions
    MaxExt,              \* bound on external concurrent mutations
    MaxCrash,            \* bound on daemon crash/restart cycles
    GuardLocalMutations  \* FALSE = unguarded executor, TRUE = guarded executor

ASSUME Paths = {"p1", "p2"}
ASSUME MaxVer \in Nat /\ MaxVer >= 4
ASSUME MaxExt \in Nat
ASSUME MaxCrash \in Nat
ASSUME GuardLocalMutations \in BOOLEAN

NONE == 0
OtherPath(p) == IF p = "p1" THEN "p2" ELSE "p1"

EmptyLocal == [present |-> FALSE, ver |-> 0, fid |-> 0]
EmptyRemote == [present |-> FALSE, ver |-> 0, rid |-> 0]
EmptyBase == [present |-> FALSE, ver |-> 0, fid |-> 0, rid |-> 0]

LocalItem(v, f) == [present |-> TRUE, ver |-> v, fid |-> f]
RemoteItem(v, r) == [present |-> TRUE, ver |-> v, rid |-> r]
BaseItem(v, f, r) == [present |-> TRUE, ver |-> v, fid |-> f, rid |-> r]

HasLocalChanged(b, l) ==
    \/ ~b.present
    \/ ~l.present
    \/ b.ver # l.ver
    \/ b.fid # l.fid

HasRemoteChanged(b, r, moved) ==
    \/ ~b.present
    \/ ~r.present
    \/ b.ver # r.ver
    \/ (~moved /\ b.rid # r.rid)

VARIABLES
    mode,              \* "two_way" | "backup" | "download"
    policy,            \* "queue" | "auto_rename"
    backupDelRemote,   \* BOOLEAN (meaningful when mode = "backup")
    downloadDelLocal,  \* BOOLEAN (meaningful when mode = "download")

    base,              \* [Paths -> BaseEntry]
    local,             \* [Paths -> LocalEntry]
    remote,            \* [Paths -> RemoteEntry]
    pending,           \* set of pending conflicts
    conflictCopies,    \* set of preserved version ids saved under conflict copy names
    unsyncExcluded,    \* [Paths -> BOOLEAN]
    localIgnored,      \* [Paths -> BOOLEAN]

    phase,             \* "idle" | "executing"
    planQueue,         \* sequence of planned actions
    needsRescan,       \* BOOLEAN
    dirty,             \* BOOLEAN (something changed since last converged idle)

    \* Swap staging & journal (modeling executionSession swapJournal / stagedBaseTrees)
    swapStage,         \* [present |-> BOOLEAN, entry |-> LocalEntry, origPath |-> Paths \cup {"none"}, base |-> BaseEntry]
    swapJournal,       \* sequence of move records for rollbackSwap
    deferredBaseDel,   \* set of paths whose Base deletes are deferred until swap finishes
    downloadTmp,       \* [present |-> BOOLEAN, ver |-> 0..MaxVer]

    \* Ghost state for safety invariants
    nextVer,           \* next fresh content version
    nextID,            \* next fresh local_file_id / remote_id
    extCount,          \* external mutations performed so far
    crashCount,        \* crashes performed so far
    unsyncedLocalVers, \* set of user-written local versions not yet synced or explicitly discarded
    protectedUnsync,   \* set of paths currently protected by SkipUnsyncProtected
    strandedSwaps      \* set of versions preserved on disk as .insync-alt.tmp.swap-* across crash

vars == <<
    mode, policy, backupDelRemote, downloadDelLocal,
    base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored,
    phase, planQueue, needsRescan, dirty,
    swapStage, swapJournal, deferredBaseDel, downloadTmp,
    nextVer, nextID, extCount, crashCount,
    unsyncedLocalVers, protectedUnsync, strandedSwaps
>>

-----------------------------------------------------------------------------
(* Helper predicates *)

HasPendingAt(p, pendSet) == \E c \in pendSet : c.path = p

IsPreservedAnywhere(v) ==
    \/ \E p \in Paths : (local[p].present /\ local[p].ver = v)
    \/ \E p \in Paths : (remote[p].present /\ remote[p].ver = v)
    \/ v \in conflictCopies
    \/ v \in strandedSwaps
    \/ (swapStage.present /\ swapStage.entry.ver = v)
    \/ \E c \in pending : c.localVer = v

Act(kind, p, target, expLocal, expRemote, expBase, ckind) ==
    [
        kind |-> kind,
        path |-> p,
        target |-> target,
        expLocal |-> expLocal,
        expRemote |-> expRemote,
        expBase |-> expBase,
        ckind |-> ckind
    ]

-----------------------------------------------------------------------------
(* Pure 3-way Planner matching internal/planner *)

PlanConflictTwoWay(p, ckind, pol, expL, expR, expB) ==
    IF pol = "queue" THEN
        << Act("record_conflict", p, "none", expL, expR, expB, ckind) >>
    ELSE IF ckind = "local_edit_remote_edit" THEN
        << Act("auto_rename_local", p, p, expL, expR, expB, ckind),
           Act("download", p, "none", EmptyLocal, expR, expB, "none") >>
    ELSE IF ckind = "local_edit_remote_delete" THEN
        << Act("auto_rename_local", p, p, expL, EmptyRemote, expB, ckind) >>
    ELSE \* local_delete_remote_edit
        << Act("download", p, "none", EmptyLocal, expR, expB, "none") >>

PlanConflictBackup(p, ckind, pol, expL, expR, expB) ==
    IF pol = "queue" THEN
        << Act("record_conflict", p, "none", expL, expR, expB, ckind) >>
    ELSE
        (IF expR.present THEN << Act("auto_rename_remote", p, p, expL, expR, expB, ckind) >> ELSE << >>)
        \o
        (IF expL.present THEN << Act("upload", p, "none", expL, EmptyRemote, expB, "none") >> ELSE << >>)

PlanSingleTriple(p, m, pol, delRem, delLoc, b, l, r) ==
    IF m = "two_way" THEN
        CASE ~b.present /\ l.present /\ ~r.present ->
                << Act("upload", p, "none", l, EmptyRemote, EmptyBase, "none") >>
          [] ~b.present /\ ~l.present /\ r.present ->
                << Act("download", p, "none", EmptyLocal, r, EmptyBase, "none") >>
          [] ~b.present /\ l.present /\ r.present ->
                IF l.ver = r.ver THEN
                    << Act("mark_synced", p, "none", l, r, EmptyBase, "none") >>
                ELSE
                    PlanConflictTwoWay(p, "local_edit_remote_edit", pol, l, r, EmptyBase)
          [] b.present /\ l.present /\ r.present ->
                LET lc == HasLocalChanged(b, l)
                    rc == HasRemoteChanged(b, r, FALSE)
                IN
                IF ~lc /\ ~rc THEN << >>
                ELSE IF lc /\ ~rc THEN << Act("upload", p, "none", l, r, b, "none") >>
                ELSE IF ~lc /\ rc THEN << Act("download", p, "none", l, r, b, "none") >>
                ELSE IF l.ver = r.ver THEN << Act("mark_synced", p, "none", l, r, b, "none") >>
                ELSE PlanConflictTwoWay(p, "local_edit_remote_edit", pol, l, r, b)
          [] b.present /\ l.present /\ ~r.present ->
                IF ~HasLocalChanged(b, l) THEN
                    << Act("delete_local", p, "none", l, EmptyRemote, b, "none") >>
                ELSE
                    PlanConflictTwoWay(p, "local_edit_remote_delete", pol, l, EmptyRemote, b)
          [] b.present /\ ~l.present /\ r.present ->
                IF ~HasRemoteChanged(b, r, FALSE) THEN
                    << Act("delete_remote", p, "none", EmptyLocal, r, b, "none") >>
                ELSE
                    PlanConflictTwoWay(p, "local_delete_remote_edit", pol, EmptyLocal, r, b)
          [] b.present /\ ~l.present /\ ~r.present ->
                << Act("mark_synced", p, "none", EmptyLocal, EmptyRemote, b, "none") >>
          [] OTHER -> << >>
    ELSE IF m = "backup" THEN
        CASE ~b.present /\ l.present /\ ~r.present ->
                << Act("upload", p, "none", l, EmptyRemote, EmptyBase, "none") >>
          [] ~b.present /\ ~l.present /\ r.present ->
                << >> \* backup never downloads or deletes local
          [] ~b.present /\ l.present /\ r.present ->
                IF l.ver = r.ver THEN
                    << Act("mark_synced", p, "none", l, r, EmptyBase, "none") >>
                ELSE
                    PlanConflictBackup(p, "local_edit_remote_edit", pol, l, r, EmptyBase)
          [] b.present /\ l.present /\ r.present ->
                LET lc == HasLocalChanged(b, l)
                    rc == HasRemoteChanged(b, r, FALSE)
                IN
                IF ~lc /\ ~rc THEN << >>
                ELSE IF lc /\ ~rc THEN << Act("upload", p, "none", l, r, b, "none") >>
                ELSE IF l.ver = r.ver THEN << Act("mark_synced", p, "none", l, r, b, "none") >>
                ELSE PlanConflictBackup(p, "local_edit_remote_edit", pol, l, r, b)
          [] b.present /\ l.present /\ ~r.present ->
                << Act("upload", p, "none", l, EmptyRemote, b, "none") >>
          [] b.present /\ ~l.present /\ r.present ->
                IF ~delRem THEN << >>
                ELSE IF ~HasRemoteChanged(b, r, FALSE) THEN
                    << Act("delete_remote", p, "none", EmptyLocal, r, b, "none") >>
                ELSE IF pol = "queue" THEN
                    PlanConflictBackup(p, "local_delete_remote_edit", pol, EmptyLocal, r, b)
                ELSE
                    << Act("auto_rename_remote", p, p, EmptyLocal, r, b, "local_delete_remote_edit") >>
          [] b.present /\ ~l.present /\ ~r.present ->
                << Act("mark_synced", p, "none", EmptyLocal, EmptyRemote, b, "none") >>
          [] OTHER -> << >>
    ELSE \* m = "download"
        CASE ~b.present /\ l.present /\ ~r.present ->
                << >> \* download never uploads local-only files
          [] ~b.present /\ ~l.present /\ r.present ->
                << Act("download", p, "none", EmptyLocal, r, EmptyBase, "none") >>
          [] ~b.present /\ l.present /\ r.present ->
                IF l.ver = r.ver THEN
                    << Act("mark_synced", p, "none", l, r, EmptyBase, "none") >>
                ELSE
                    PlanConflictTwoWay(p, "local_edit_remote_edit", pol, l, r, EmptyBase)
          [] b.present /\ l.present /\ r.present ->
                LET lc == HasLocalChanged(b, l)
                    rc == HasRemoteChanged(b, r, FALSE)
                IN
                IF ~rc THEN << >> \* preserve local edit untouched; retain Base
                ELSE IF ~lc THEN << Act("download", p, "none", l, r, b, "none") >>
                ELSE IF l.ver = r.ver THEN << Act("mark_synced", p, "none", l, r, b, "none") >>
                ELSE PlanConflictTwoWay(p, "local_edit_remote_edit", pol, l, r, b)
          [] b.present /\ l.present /\ ~r.present ->
                IF ~delLoc THEN
                    << Act("mark_synced", p, "none", EmptyLocal, EmptyRemote, b, "none") >>
                ELSE IF ~HasLocalChanged(b, l) THEN
                    << Act("delete_local", p, "none", l, EmptyRemote, b, "none") >>
                ELSE
                    PlanConflictTwoWay(p, "local_edit_remote_delete", pol, l, EmptyRemote, b)
          [] b.present /\ ~l.present /\ r.present ->
                << Act("download", p, "none", EmptyLocal, r, b, "none") >>
          [] b.present /\ ~l.present /\ ~r.present ->
                << Act("mark_synced", p, "none", EmptyLocal, EmptyRemote, b, "none") >>
          [] OTHER -> << >>

ComputePlan(m, pol, delRem, delLoc, bMap, lMap, rMap, pendSet, exclMap, ignMap) ==
    LET
        \* Step 1: Unsync protection on excluded paths
        UnsyncActs(p) ==
            IF ~exclMap[p] THEN << >>
            ELSE IF lMap[p].present /\
                    (ignMap[p] \/ HasPendingAt(p, pendSet) \/ ~bMap[p].present \/ HasLocalChanged(bMap[p], lMap[p])) THEN
                << Act("skip_unsync_protected", p, "none", lMap[p], EmptyRemote, bMap[p], "none") >>
            ELSE IF lMap[p].present /\ bMap[p].present /\ ~HasLocalChanged(bMap[p], lMap[p]) /\ ~ignMap[p] THEN
                << Act("delete_local", p, "none", lMap[p], EmptyRemote, bMap[p], "none") >>
            ELSE IF ~lMap[p].present /\ bMap[p].present /\ ~HasPendingAt(p, pendSet) THEN
                << Act("mark_synced", p, "none", EmptyLocal, EmptyRemote, bMap[p], "none") >>
            ELSE << >>

        active(p) == ~exclMap[p]

        \* Step 2: 2-path move correlation (p1 <-> p2)
        IsLocalMove(src, dst) ==
            /\ m # "download"
            /\ active(src) /\ active(dst)
            /\ bMap[src].present
            /\ ~lMap[src].present
            /\ lMap[dst].present
            /\ lMap[dst].fid = bMap[src].fid
            /\ (~bMap[dst].present \/ bMap[dst].fid # lMap[dst].fid)
            /\ ~HasPendingAt(src, pendSet) /\ ~HasPendingAt(dst, pendSet)

        IsRemoteMove(src, dst) ==
            /\ m # "backup"
            /\ active(src) /\ active(dst)
            /\ bMap[src].present
            /\ ~rMap[src].present
            /\ rMap[dst].present
            /\ rMap[dst].rid = bMap[src].rid
            /\ (~bMap[dst].present \/ bMap[dst].rid # rMap[dst].rid)
            /\ ~HasPendingAt(src, pendSet) /\ ~HasPendingAt(dst, pendSet)

        localSwap ==
            /\ IsLocalMove("p1", "p2") /\ IsLocalMove("p2", "p1")
            /\ ~IsRemoteMove("p1", "p2") /\ ~IsRemoteMove("p2", "p1")
            /\ rMap["p1"].present /\ rMap["p2"].present
            /\ rMap["p1"].rid = bMap["p1"].rid /\ rMap["p2"].rid = bMap["p2"].rid

        remoteSwap ==
            /\ IsRemoteMove("p1", "p2") /\ IsRemoteMove("p2", "p1")
            /\ ~IsLocalMove("p1", "p2") /\ ~IsLocalMove("p2", "p1")
            /\ lMap["p1"].present /\ lMap["p2"].present
            /\ lMap["p1"].fid = bMap["p1"].fid /\ lMap["p2"].fid = bMap["p2"].fid

        \* Single move p1 -> p2 or p2 -> p1 where destination is unoccupied
        SingleLocalMove(src, dst) ==
            /\ IsLocalMove(src, dst)
            /\ ~IsRemoteMove(src, dst) /\ ~IsRemoteMove(dst, src)
            /\ ~IsLocalMove(dst, src)
            /\ rMap[src].present /\ rMap[src].rid = bMap[src].rid
            /\ ~rMap[dst].present

        SingleRemoteMove(src, dst) ==
            /\ IsRemoteMove(src, dst)
            /\ ~IsLocalMove(src, dst) /\ ~IsLocalMove(dst, src)
            /\ ~IsRemoteMove(dst, src)
            /\ lMap[src].present /\ lMap[src].fid = bMap[src].fid
            /\ ~lMap[dst].present

        PostMove(p, oldP, lEntry, rEntry, bEntry, remMoved) ==
            LET lc == HasLocalChanged(bEntry, lEntry)
                rc == HasRemoteChanged(bEntry, rEntry, remMoved)
            IN
            IF ~lc /\ ~rc THEN << >>
            ELSE IF m = "backup" THEN
                IF rc THEN
                    (IF lEntry.ver = rEntry.ver THEN << Act("mark_synced", p, "none", lEntry, rEntry, bEntry, "none") >>
                     ELSE PlanConflictBackup(p, "local_edit_remote_edit", pol, lEntry, rEntry, bEntry))
                ELSE << Act("upload", p, "none", lEntry, rEntry, bEntry, "none") >>
            ELSE IF m = "download" THEN
                IF ~rc THEN << >>
                ELSE IF ~lc THEN << Act("download", p, "none", lEntry, rEntry, bEntry, "none") >>
                ELSE IF lEntry.ver = rEntry.ver THEN << Act("mark_synced", p, "none", lEntry, rEntry, bEntry, "none") >>
                ELSE PlanConflictTwoWay(p, "local_edit_remote_edit", pol, lEntry, rEntry, bEntry)
            ELSE
                IF lc /\ ~rc THEN << Act("upload", p, "none", lEntry, rEntry, bEntry, "none") >>
                ELSE IF ~lc /\ rc THEN << Act("download", p, "none", lEntry, rEntry, bEntry, "none") >>
                ELSE IF lEntry.ver = rEntry.ver THEN << Act("mark_synced", p, "none", lEntry, rEntry, bEntry, "none") >>
                ELSE PlanConflictTwoWay(p, "local_edit_remote_edit", pol, lEntry, rEntry, bEntry)

        swapActs ==
            IF remoteSwap THEN
                \* Staging swap on local side followed by any post-move diff
                << Act("move_local", "p1", "swap", lMap["p1"], rMap["p2"], bMap["p1"], "none"),
                   Act("move_local", "p2", "p1",   lMap["p2"], rMap["p1"], bMap["p2"], "none"),
                   Act("move_local", "swap", "p2", lMap["p1"], rMap["p2"], bMap["p1"], "none") >>
                \o PostMove("p2", "p1", lMap["p1"], rMap["p2"], bMap["p1"], TRUE)
                \o PostMove("p1", "p2", lMap["p2"], rMap["p1"], bMap["p2"], TRUE)
            ELSE IF localSwap THEN
                << Act("move_remote", "p1", "swap", lMap["p2"], rMap["p1"], bMap["p1"], "none"),
                   Act("move_remote", "p2", "p1",   lMap["p1"], rMap["p2"], bMap["p2"], "none"),
                   Act("move_remote", "swap", "p2", lMap["p2"], rMap["p1"], bMap["p1"], "none") >>
                \o PostMove("p2", "p1", lMap["p2"], rMap["p1"], bMap["p1"], FALSE)
                \o PostMove("p1", "p2", lMap["p1"], rMap["p2"], bMap["p2"], FALSE)
            ELSE << >>

        moveActs ==
            IF swapActs # << >> THEN swapActs
            ELSE IF SingleLocalMove("p1", "p2") THEN
                << Act("move_remote", "p1", "p2", lMap["p2"], rMap["p1"], bMap["p1"], "none") >>
                \o PostMove("p2", "p1", lMap["p2"], rMap["p1"], bMap["p1"], FALSE)
            ELSE IF SingleLocalMove("p2", "p1") THEN
                << Act("move_remote", "p2", "p1", lMap["p1"], rMap["p2"], bMap["p2"], "none") >>
                \o PostMove("p1", "p2", lMap["p1"], rMap["p2"], bMap["p2"], FALSE)
            ELSE IF SingleRemoteMove("p1", "p2") THEN
                << Act("move_local", "p1", "p2", lMap["p1"], rMap["p2"], bMap["p1"], "none") >>
                \o PostMove("p2", "p1", lMap["p1"], rMap["p2"], bMap["p1"], TRUE)
            ELSE IF SingleRemoteMove("p2", "p1") THEN
                << Act("move_local", "p2", "p1", lMap["p2"], rMap["p1"], bMap["p2"], "none") >>
                \o PostMove("p1", "p2", lMap["p2"], rMap["p1"], bMap["p2"], TRUE)
            ELSE << >>

        consumedByMove ==
            \/ localSwap \/ remoteSwap
            \/ SingleLocalMove("p1", "p2") \/ SingleLocalMove("p2", "p1")
            \/ SingleRemoteMove("p1", "p2") \/ SingleRemoteMove("p2", "p1")

        TripleActs(p) ==
            IF consumedByMove \/ ~active(p) \/ HasPendingAt(p, pendSet) THEN << >>
            ELSE PlanSingleTriple(p, m, pol, delRem, delLoc, bMap[p], lMap[p], rMap[p])
    IN
        UnsyncActs("p1") \o UnsyncActs("p2") \o moveActs \o TripleActs("p1") \o TripleActs("p2")

-----------------------------------------------------------------------------
(* Initial states *)

InitialSyncConfigs ==
    { [b |-> [p \in Paths |-> EmptyBase],
       l |-> [p \in Paths |-> EmptyLocal],
       r |-> [p \in Paths |-> EmptyRemote],
       nv |-> 1, nid |-> 1],
      [b |-> [p \in Paths |-> IF p = "p1" THEN BaseItem(1, 1, 1) ELSE EmptyBase],
       l |-> [p \in Paths |-> IF p = "p1" THEN LocalItem(1, 1) ELSE EmptyLocal],
       r |-> [p \in Paths |-> IF p = "p1" THEN RemoteItem(1, 1) ELSE EmptyRemote],
       nv |-> 2, nid |-> 2],
      [b |-> [p \in Paths |-> IF p = "p1" THEN BaseItem(1, 1, 1) ELSE BaseItem(2, 2, 2)],
       l |-> [p \in Paths |-> IF p = "p1" THEN LocalItem(1, 1) ELSE LocalItem(2, 2)],
       r |-> [p \in Paths |-> IF p = "p1" THEN RemoteItem(1, 1) ELSE RemoteItem(2, 2)],
       nv |-> 3, nid |-> 3]
    }

Init ==
    /\ mode \in {"two_way", "backup", "download"}
    /\ policy \in {"queue", "auto_rename"}
    /\ backupDelRemote \in (IF mode = "backup" THEN BOOLEAN ELSE {FALSE})
    /\ downloadDelLocal \in (IF mode = "download" THEN BOOLEAN ELSE {FALSE})
    /\ \E cfg \in InitialSyncConfigs :
        /\ base = cfg.b
        /\ local = cfg.l
        /\ remote = cfg.r
        /\ nextVer = cfg.nv
        /\ nextID = cfg.nid
    /\ pending = {}
    /\ conflictCopies = {}
    /\ unsyncExcluded = [p \in Paths |-> FALSE]
    /\ localIgnored = [p \in Paths |-> FALSE]
    /\ phase = "idle"
    /\ planQueue = << >>
    /\ needsRescan = FALSE
    /\ dirty = FALSE
    /\ swapStage = [present |-> FALSE, entry |-> EmptyLocal, origPath |-> "none", base |-> EmptyBase]
    /\ swapJournal = << >>
    /\ deferredBaseDel = {}
    /\ downloadTmp = [present |-> FALSE, ver |-> 0]
    /\ extCount = 0
    /\ crashCount = 0
    /\ unsyncedLocalVers = {}
    /\ protectedUnsync = {}
    /\ strandedSwaps = {}

-----------------------------------------------------------------------------
(* Engine Pass Lifecycle & Executor Steps *)

HasActionableWork(plan) ==
    \E i \in 1..Len(plan) : plan[i].kind # "skip_unsync_protected"

StartPass ==
    /\ phase = "idle"
    /\ LET plan == ComputePlan(mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, unsyncExcluded, localIgnored)
       IN
       /\ (dirty \/ needsRescan \/ HasActionableWork(plan))
       /\ planQueue' = plan
       /\ phase' = IF plan = << >> THEN "idle" ELSE "executing"
       /\ needsRescan' = FALSE
       /\ dirty' = FALSE
       /\ protectedUnsync' = { a.path : a \in { plan[i] : i \in 1..Len(plan) } } \cap
            { p \in Paths : \E i \in 1..Len(plan) : plan[i].kind = "skip_unsync_protected" /\ plan[i].path = p }
       /\ UNCHANGED <<
            mode, policy, backupDelRemote, downloadDelLocal,
            base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored,
            swapStage, swapJournal, deferredBaseDel, downloadTmp,
            nextVer, nextID, extCount, crashCount, unsyncedLocalVers, strandedSwaps
          >>

LocalMatchesExpected(cur, exp) ==
    IF ~exp.present THEN ~cur.present
    ELSE cur.present /\ cur.ver = exp.ver /\ cur.fid = exp.fid

\* Helper to flush deferred base deletes when a swap finishes
FinishSwapCleanup ==
    /\ swapStage' = [present |-> FALSE, entry |-> EmptyLocal, origPath |-> "none", base |-> EmptyBase]
    /\ swapJournal' = << >>
    /\ deferredBaseDel' = {}

\* Rollback swap moves in reverse order on mid-swap failure without overwriting concurrent local files
DoRollbackSwap(curLocal, curRemote, curBase) ==
    /\ phase' = "idle"
    /\ planQueue' = << >>
    /\ needsRescan' = TRUE
    /\ dirty' = TRUE
    \* Restore the initial pivot from swapStage back to origPath if still staged
    /\ IF swapStage.present THEN
          IF Len(swapJournal) >= 1 /\ swapJournal[1].isLocal THEN
              LET p1 == swapStage.origPath
                  p2 == OtherPath(p1)
                  movedSecond == Len(swapJournal) >= 2
              IN
              /\ IF movedSecond THEN
                     IF curLocal[p2].present THEN
                         \* Concurrent file created at p2: abort rollback rename rather than overwriting p2
                         /\ local' = curLocal
                         /\ base' = curBase
                         /\ strandedSwaps' = strandedSwaps \cup {swapStage.entry.ver}
                     ELSE
                         /\ local' = [curLocal EXCEPT ![p1] = swapStage.entry, ![p2] = curLocal[p1]]
                         /\ base' = [curBase EXCEPT ![p1] = swapStage.base, ![p2] = IF Len(swapJournal[2].prev) > 0 THEN swapJournal[2].prev[1] ELSE EmptyBase]
                         /\ strandedSwaps' = strandedSwaps
                 ELSE
                     IF curLocal[p1].present THEN
                         /\ local' = curLocal
                         /\ base' = curBase
                         /\ strandedSwaps' = strandedSwaps \cup {swapStage.entry.ver}
                     ELSE
                         /\ local' = [curLocal EXCEPT ![p1] = swapStage.entry]
                         /\ base' = [curBase EXCEPT ![p1] = swapStage.base]
                         /\ strandedSwaps' = strandedSwaps
              /\ remote' = curRemote
          ELSE IF Len(swapJournal) >= 1 /\ ~swapJournal[1].isLocal THEN
              LET p1 == swapStage.origPath
                  p2 == OtherPath(p1)
                  movedSecond == Len(swapJournal) >= 2
              IN
              /\ IF movedSecond THEN
                     /\ remote' = [curRemote EXCEPT ![p1] = RemoteItem(swapStage.entry.ver, swapStage.base.rid), ![p2] = curRemote[p1]]
                     /\ base' = [curBase EXCEPT ![p1] = swapStage.base, ![p2] = IF Len(swapJournal[2].prev) > 0 THEN swapJournal[2].prev[1] ELSE EmptyBase]
                 ELSE
                     /\ remote' = [curRemote EXCEPT ![p1] = RemoteItem(swapStage.entry.ver, swapStage.base.rid)]
                     /\ base' = [curBase EXCEPT ![p1] = swapStage.base]
              /\ local' = curLocal
              /\ strandedSwaps' = strandedSwaps
          ELSE
              /\ local' = curLocal /\ remote' = curRemote /\ base' = curBase
              /\ strandedSwaps' = strandedSwaps
       ELSE
          /\ local' = curLocal /\ remote' = curRemote /\ base' = curBase
          /\ strandedSwaps' = strandedSwaps
    /\ FinishSwapCleanup

StepExecute ==
    /\ phase = "executing"
    /\ Len(planQueue) > 0
    /\ LET act == Head(planQueue)
           rest == Tail(planQueue)
       IN
       CASE act.kind = "upload" ->
            IF ~local[act.path].present \/
               (act.expLocal.present /\ ~LocalMatchesExpected(local[act.path], act.expLocal)) THEN
                \* errLocalVanished: local may mutate/vanish either before remote PUT or after PUT + upsertBase
                \/ ( /\ needsRescan' = TRUE
                     /\ dirty' = TRUE
                     /\ planQueue' = rest
                     /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                     /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>> )
                \/ ( /\ act.expLocal.present
                     /\ LET ridNew == IF remote[act.path].present THEN remote[act.path].rid
                                      ELSE IF act.expBase.present /\ act.expBase.rid # 0 THEN act.expBase.rid
                                      ELSE nextID
                            bumpID == IF remote[act.path].present \/ (act.expBase.present /\ act.expBase.rid # 0) THEN 0 ELSE 1
                        IN
                        /\ remote' = [remote EXCEPT ![act.path] = RemoteItem(act.expLocal.ver, ridNew)]
                        /\ base' = [base EXCEPT ![act.path] = BaseItem(act.expLocal.ver, act.expLocal.fid, ridNew)]
                        /\ nextID' = nextID + bumpID
                        /\ unsyncedLocalVers' = unsyncedLocalVers \ {act.expLocal.ver}
                        /\ needsRescan' = TRUE
                        /\ dirty' = TRUE
                        /\ planQueue' = rest
                        /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                        /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, extCount, crashCount, protectedUnsync, strandedSwaps>> )
            ELSE
                LET lNow == local[act.path]
                    ridNew == IF remote[act.path].present THEN remote[act.path].rid
                              ELSE IF act.expBase.present /\ act.expBase.rid # 0 THEN act.expBase.rid
                              ELSE nextID
                    bumpID == IF remote[act.path].present \/ (act.expBase.present /\ act.expBase.rid # 0) THEN 0 ELSE 1
                IN
                /\ remote' = [remote EXCEPT ![act.path] = RemoteItem(lNow.ver, ridNew)]
                /\ base' = [base EXCEPT ![act.path] = BaseItem(lNow.ver, lNow.fid, ridNew)]
                /\ nextID' = nextID + bumpID
                /\ unsyncedLocalVers' = unsyncedLocalVers \ {lNow.ver}
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, extCount, crashCount, protectedUnsync, strandedSwaps>>

         [] act.kind = "download" ->
            IF GuardLocalMutations /\ ~LocalMatchesExpected(local[act.path], act.expLocal) THEN
                \* Guarded: concurrent local create/edit detected before commit -> abort overwrite & rescan
                /\ needsRescan' = TRUE
                /\ dirty' = TRUE
                /\ downloadTmp' = [present |-> FALSE, ver |-> 0]
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                LET rNow == IF remote[act.path].present THEN remote[act.path] ELSE act.expRemote
                    fidNew == IF local[act.path].present THEN local[act.path].fid ELSE nextID
                    bumpID == IF local[act.path].present THEN 0 ELSE 1
                IN
                /\ local' = [local EXCEPT ![act.path] = LocalItem(rNow.ver, fidNew)]
                /\ base' = [base EXCEPT ![act.path] = BaseItem(rNow.ver, fidNew, rNow.rid)]
                /\ nextID' = nextID + bumpID
                /\ downloadTmp' = [present |-> FALSE, ver |-> 0]
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, nextVer, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "delete_local" ->
            IF GuardLocalMutations /\ act.expLocal.present /\ ~LocalMatchesExpected(local[act.path], act.expLocal) THEN
                \* Guarded: local modified since scan -> preserve local & Base, trigger rescan
                /\ needsRescan' = TRUE
                /\ dirty' = TRUE
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                /\ local' = [local EXCEPT ![act.path] = EmptyLocal]
                /\ base' = [base EXCEPT ![act.path] = EmptyBase]
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "delete_remote" ->
            /\ remote' = [remote EXCEPT ![act.path] = EmptyRemote]
            /\ base' = [base EXCEPT ![act.path] = EmptyBase]
            /\ planQueue' = rest
            /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
            /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "move_local" ->
            IF act.target = "swap" THEN
                IF ~local[act.path].present \/ swapStage.present \/
                   (GuardLocalMutations /\ ~LocalMatchesExpected(local[act.path], act.expLocal)) THEN
                    /\ needsRescan' = TRUE /\ dirty' = TRUE /\ planQueue' = << >> /\ phase' = "idle"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
                ELSE
                    /\ swapStage' = [present |-> TRUE, entry |-> local[act.path], origPath |-> act.path, base |-> base[act.path]]
                    /\ local' = [local EXCEPT ![act.path] = EmptyLocal]
                    /\ base' = [base EXCEPT ![act.path] = EmptyBase]
                    /\ deferredBaseDel' = deferredBaseDel \cup {act.path}
                    /\ swapJournal' = Append(swapJournal, [isLocal |-> TRUE, from |-> act.path, to |-> "swap", prev |-> << base[act.path] >>])
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE IF act.path = "swap" THEN
                IF ~swapStage.present \/ (GuardLocalMutations /\ local[act.target].present) THEN
                    /\ DoRollbackSwap(local, remote, base)
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, pending, conflictCopies, unsyncExcluded, localIgnored, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync>>
                ELSE
                    LET ent == swapStage.entry
                        bOld == act.expBase
                        newBase == IF bOld.present /\ HasLocalChanged(bOld, ent)
                                   THEN BaseItem(bOld.ver, bOld.fid, act.expRemote.rid)
                                   ELSE BaseItem(ent.ver, ent.fid, act.expRemote.rid)
                    IN
                    /\ local' = [local EXCEPT ![act.target] = ent]
                    /\ base' = [base EXCEPT ![act.target] = newBase]
                    /\ FinishSwapCleanup
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE \* normal move or middle step of swap (act.path -> act.target)
                IF ~local[act.path].present \/
                   (GuardLocalMutations /\
                    (~LocalMatchesExpected(local[act.path], act.expLocal) \/ local[act.target].present)) THEN
                    IF swapStage.present THEN
                        /\ DoRollbackSwap(local, remote, base)
                        /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, pending, conflictCopies, unsyncExcluded, localIgnored, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync>>
                    ELSE
                        /\ needsRescan' = TRUE /\ dirty' = TRUE
                        /\ planQueue' = rest
                        /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                        /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
                ELSE
                    LET srcEnt == local[act.path]
                        bOld == act.expBase
                        newBase == IF bOld.present /\ HasLocalChanged(bOld, srcEnt)
                                   THEN BaseItem(bOld.ver, bOld.fid, act.expRemote.rid)
                                   ELSE BaseItem(srcEnt.ver, srcEnt.fid, act.expRemote.rid)
                    IN
                    /\ local' = [local EXCEPT ![act.path] = EmptyLocal, ![act.target] = srcEnt]
                    /\ base' = [base EXCEPT ![act.path] = EmptyBase, ![act.target] = newBase]
                    /\ swapJournal' = IF swapStage.present
                                      THEN Append(swapJournal, [isLocal |-> TRUE, from |-> act.path, to |-> act.target, prev |-> << base[act.path] >>])
                                      ELSE swapJournal
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "move_remote" ->
            IF act.target = "swap" THEN
                IF ~remote[act.path].present \/ swapStage.present THEN
                    /\ needsRescan' = TRUE /\ dirty' = TRUE /\ planQueue' = << >> /\ phase' = "idle"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
                ELSE
                    /\ swapStage' = [present |-> TRUE, entry |-> LocalItem(remote[act.path].ver, act.expLocal.fid), origPath |-> act.path, base |-> base[act.path]]
                    /\ remote' = [remote EXCEPT ![act.path] = EmptyRemote]
                    /\ base' = [base EXCEPT ![act.path] = EmptyBase]
                    /\ deferredBaseDel' = deferredBaseDel \cup {act.path}
                    /\ swapJournal' = Append(swapJournal, [isLocal |-> FALSE, from |-> act.path, to |-> "swap", prev |-> << base[act.path] >>])
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE IF act.path = "swap" THEN
                IF ~swapStage.present \/ remote[act.target].present THEN
                    /\ DoRollbackSwap(local, remote, base)
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, pending, conflictCopies, unsyncExcluded, localIgnored, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync>>
                ELSE
                    LET ent == RemoteItem(swapStage.entry.ver, swapStage.base.rid)
                        bOld == act.expBase
                        newBase == IF bOld.present /\ HasRemoteChanged(bOld, ent, TRUE)
                                   THEN BaseItem(bOld.ver, act.expLocal.fid, ent.rid)
                                   ELSE BaseItem(ent.ver, act.expLocal.fid, ent.rid)
                    IN
                    /\ remote' = [remote EXCEPT ![act.target] = ent]
                    /\ base' = [base EXCEPT ![act.target] = newBase]
                    /\ FinishSwapCleanup
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                IF ~remote[act.path].present \/ remote[act.target].present THEN
                    IF swapStage.present THEN
                        /\ DoRollbackSwap(local, remote, base)
                        /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, pending, conflictCopies, unsyncExcluded, localIgnored, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync>>
                    ELSE
                        /\ needsRescan' = TRUE /\ dirty' = TRUE
                        /\ planQueue' = rest
                        /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                        /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
                ELSE
                    LET srcEnt == remote[act.path]
                        bOld == act.expBase
                        newBase == IF bOld.present /\ HasRemoteChanged(bOld, srcEnt, TRUE)
                                   THEN BaseItem(bOld.ver, act.expLocal.fid, srcEnt.rid)
                                   ELSE BaseItem(srcEnt.ver, act.expLocal.fid, srcEnt.rid)
                    IN
                    /\ remote' = [remote EXCEPT ![act.path] = EmptyRemote, ![act.target] = srcEnt]
                    /\ base' = [base EXCEPT ![act.path] = EmptyBase, ![act.target] = newBase]
                    /\ swapJournal' = IF swapStage.present
                                      THEN Append(swapJournal, [isLocal |-> FALSE, from |-> act.path, to |-> act.target, prev |-> << base[act.path] >>])
                                      ELSE swapJournal
                    /\ planQueue' = rest
                    /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "record_conflict" ->
            LET lv == IF act.expLocal.present THEN act.expLocal.ver ELSE 0
                rv == IF act.expRemote.present THEN act.expRemote.ver ELSE 0
            IN
            /\ pending' = pending \cup {[path |-> act.path, kind |-> act.ckind, localVer |-> lv, remoteVer |-> rv]}
            /\ planQueue' = rest
            /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
            /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "auto_rename_local" ->
            IF ~local[act.path].present \/
               (GuardLocalMutations /\ ~LocalMatchesExpected(local[act.path], act.expLocal)) THEN
                /\ needsRescan' = TRUE /\ dirty' = TRUE
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                LET lv == local[act.path].ver
                IN
                \* In download mode, executor preserves local conflict copy in conflictCopies without uploading.
                /\ conflictCopies' = conflictCopies \cup {lv}
                /\ unsyncedLocalVers' = unsyncedLocalVers \ {lv}
                /\ local' = [local EXCEPT ![act.path] = EmptyLocal]
                /\ IF act.ckind = "local_edit_remote_delete" THEN
                       base' = [base EXCEPT ![act.path] = EmptyBase]
                   ELSE
                       base' = base
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, remote, pending, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, protectedUnsync, strandedSwaps>>

         [] act.kind = "auto_rename_remote" ->
            IF ~remote[act.path].present THEN
                /\ needsRescan' = TRUE /\ dirty' = TRUE
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                LET rv == remote[act.path].ver
                IN
                /\ conflictCopies' = conflictCopies \cup {rv}
                /\ remote' = [remote EXCEPT ![act.path] = EmptyRemote]
                /\ IF act.ckind = "local_delete_remote_edit" THEN
                       base' = [base EXCEPT ![act.path] = EmptyBase]
                   ELSE
                       base' = base
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, pending, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] act.kind = "mark_synced" ->
            IF ~act.expLocal.present /\ ~act.expRemote.present THEN
                /\ base' = [base EXCEPT ![act.path] = EmptyBase]
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>
            ELSE
                LET newB == BaseItem(act.expLocal.ver, act.expLocal.fid, act.expRemote.rid)
                IN
                /\ base' = [base EXCEPT ![act.path] = newB]
                /\ unsyncedLocalVers' = unsyncedLocalVers \ {act.expLocal.ver}
                /\ planQueue' = rest
                /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
                /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, protectedUnsync, strandedSwaps>>

         [] act.kind = "skip_unsync_protected" ->
            /\ planQueue' = rest
            /\ phase' = IF rest = << >> THEN "idle" ELSE "executing"
            /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, needsRescan, dirty, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, extCount, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

         [] OTHER -> FALSE

-----------------------------------------------------------------------------
(* User conflict resolution *)

ResolveConflict(c, res) ==
    /\ phase = "idle"
    /\ c \in pending
    /\ res \in (IF mode = "backup" THEN {"keep_local", "keep_both"}
                ELSE IF mode = "download" THEN {"keep_remote", "keep_both"}
                ELSE {"keep_local", "keep_remote", "keep_both"})
    /\ LET p == c.path
           hasL == local[p].present
           hasR == remote[p].present
       IN
       CASE res = "keep_local" ->
            IF ~hasL THEN
                /\ IF hasR THEN remote' = [remote EXCEPT ![p] = EmptyRemote] ELSE remote' = remote
                /\ base' = [base EXCEPT ![p] = EmptyBase]
                /\ local' = local
                /\ conflictCopies' = conflictCopies
                /\ unsyncedLocalVers' = unsyncedLocalVers \ {c.localVer}
                /\ nextID' = nextID
            ELSE
                LET lv == local[p].ver
                    ridNew == IF hasR THEN remote[p].rid ELSE nextID
                    bumpID == IF hasR THEN 0 ELSE 1
                IN
                /\ remote' = [remote EXCEPT ![p] = RemoteItem(lv, ridNew)]
                /\ base' = [base EXCEPT ![p] = BaseItem(lv, local[p].fid, ridNew)]
                /\ local' = local
                /\ conflictCopies' = conflictCopies
                /\ unsyncedLocalVers' = unsyncedLocalVers \ {lv, c.localVer}
                /\ nextID' = nextID + bumpID

         [] res = "keep_remote" -> \* valid in two_way and download
            /\ unsyncedLocalVers' = unsyncedLocalVers \ ({c.localVer} \cup (IF hasL THEN {local[p].ver} ELSE {}))
            /\ conflictCopies' = conflictCopies
            /\ IF ~hasR THEN
                   /\ IF hasL THEN local' = [local EXCEPT ![p] = EmptyLocal] ELSE local' = local
                   /\ base' = [base EXCEPT ![p] = EmptyBase]
                   /\ remote' = remote
                   /\ nextID' = nextID
               ELSE
                   LET rv == remote[p].ver
                       fidNew == IF hasL THEN local[p].fid ELSE nextID
                       bumpID == IF hasL THEN 0 ELSE 1
                   IN
                   /\ local' = [local EXCEPT ![p] = LocalItem(rv, fidNew)]
                   /\ base' = [base EXCEPT ![p] = BaseItem(rv, fidNew, remote[p].rid)]
                   /\ remote' = remote
                   /\ nextID' = nextID + bumpID

         [] res = "keep_both" ->
            IF mode = "backup" THEN
                /\ IF hasR THEN conflictCopies' = conflictCopies \cup {remote[p].ver} ELSE conflictCopies' = conflictCopies
                /\ IF ~hasL THEN
                       /\ remote' = [remote EXCEPT ![p] = EmptyRemote]
                       /\ base' = [base EXCEPT ![p] = EmptyBase]
                       /\ local' = local
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {c.localVer}
                       /\ nextID' = nextID
                   ELSE
                       LET lv == local[p].ver
                           ridNew == nextID
                       IN
                       /\ remote' = [remote EXCEPT ![p] = RemoteItem(lv, ridNew)]
                       /\ base' = [base EXCEPT ![p] = BaseItem(lv, local[p].fid, ridNew)]
                       /\ local' = local
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {lv, c.localVer}
                       /\ nextID' = nextID + 1
            ELSE \* two_way / download keep_both (download preserves local in conflictCopies without uploading)
                /\ IF hasL /\ ~hasR THEN
                       /\ conflictCopies' = conflictCopies \cup {local[p].ver}
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {local[p].ver, c.localVer}
                       /\ local' = [local EXCEPT ![p] = EmptyLocal]
                       /\ base' = [base EXCEPT ![p] = EmptyBase]
                       /\ remote' = remote
                       /\ nextID' = nextID
                   ELSE IF ~hasL /\ hasR THEN
                       LET rv == remote[p].ver
                           fidNew == nextID
                       IN
                       /\ local' = [local EXCEPT ![p] = LocalItem(rv, fidNew)]
                       /\ base' = [base EXCEPT ![p] = BaseItem(rv, fidNew, remote[p].rid)]
                       /\ conflictCopies' = conflictCopies
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {c.localVer}
                       /\ remote' = remote
                       /\ nextID' = nextID + 1
                   ELSE IF hasL /\ hasR THEN
                       LET lv == local[p].ver
                           rv == remote[p].ver
                           fidNew == nextID
                       IN
                       /\ conflictCopies' = conflictCopies \cup {lv}
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {lv, c.localVer}
                       /\ local' = [local EXCEPT ![p] = LocalItem(rv, fidNew)]
                       /\ base' = [base EXCEPT ![p] = BaseItem(rv, fidNew, remote[p].rid)]
                       /\ remote' = remote
                       /\ nextID' = nextID + 1
                   ELSE
                       /\ base' = [base EXCEPT ![p] = EmptyBase]
                       /\ local' = local /\ remote' = remote
                       /\ conflictCopies' = conflictCopies
                       /\ unsyncedLocalVers' = unsyncedLocalVers \ {c.localVer}
                       /\ nextID' = nextID
    /\ pending' = pending \ {c}
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, extCount, crashCount, protectedUnsync, strandedSwaps>>

-----------------------------------------------------------------------------
(* External Local & Remote Mutations (interleaved with idle or executing) *)

ExtLocalCreate(p) ==
    /\ extCount < MaxExt /\ nextVer <= MaxVer
    /\ ~local[p].present /\ ~unsyncExcluded[p]
    /\ local' = [local EXCEPT ![p] = LocalItem(nextVer, nextID)]
    /\ unsyncedLocalVers' = unsyncedLocalVers \cup {nextVer}
    /\ nextVer' = nextVer + 1
    /\ nextID' = nextID + 1
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, remote, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, crashCount, protectedUnsync, strandedSwaps>>

ExtLocalModify(p) ==
    /\ extCount < MaxExt /\ nextVer <= MaxVer
    /\ local[p].present /\ ~unsyncExcluded[p]
    /\ LET prevVer == local[p].ver
       IN
       /\ local' = [local EXCEPT ![p] = LocalItem(nextVer, local[p].fid)]
       /\ unsyncedLocalVers' = (unsyncedLocalVers \ {prevVer}) \cup {nextVer}
       /\ nextVer' = nextVer + 1
       /\ extCount' = extCount + 1
       /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, remote, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextID, crashCount, protectedUnsync, strandedSwaps>>

ExtLocalDelete(p) ==
    /\ extCount < MaxExt
    /\ local[p].present /\ ~unsyncExcluded[p]
    /\ LET prevVer == local[p].ver
       IN
       /\ local' = [local EXCEPT ![p] = EmptyLocal]
       /\ unsyncedLocalVers' = unsyncedLocalVers \ {prevVer}
       /\ extCount' = extCount + 1
       /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, remote, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, protectedUnsync, strandedSwaps>>

ExtLocalMove(src) ==
    /\ extCount < MaxExt
    /\ LET dst == OtherPath(src)
       IN
       /\ local[src].present /\ ~local[dst].present
       /\ ~unsyncExcluded[src] /\ ~unsyncExcluded[dst]
       /\ local' = [local EXCEPT ![src] = EmptyLocal, ![dst] = local[src]]
       /\ extCount' = extCount + 1
       /\ dirty' = TRUE
       /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, remote, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtLocalSwap ==
    /\ extCount < MaxExt
    /\ local["p1"].present /\ local["p2"].present
    /\ ~unsyncExcluded["p1"] /\ ~unsyncExcluded["p2"]
    /\ local' = [local EXCEPT !["p1"] = local["p2"], !["p2"] = local["p1"]]
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, remote, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtRemoteCreate(p) ==
    /\ extCount < MaxExt /\ nextVer <= MaxVer
    /\ ~remote[p].present
    /\ remote' = [remote EXCEPT ![p] = RemoteItem(nextVer, nextID)]
    /\ nextVer' = nextVer + 1
    /\ nextID' = nextID + 1
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtRemoteModify(p) ==
    /\ extCount < MaxExt /\ nextVer <= MaxVer
    /\ remote[p].present
    /\ remote' = [remote EXCEPT ![p] = RemoteItem(nextVer, remote[p].rid)]
    /\ nextVer' = nextVer + 1
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtRemoteDelete(p) ==
    /\ extCount < MaxExt
    /\ remote[p].present
    /\ remote' = [remote EXCEPT ![p] = EmptyRemote]
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtRemoteMove(src) ==
    /\ extCount < MaxExt
    /\ LET dst == OtherPath(src)
       IN
       /\ remote[src].present /\ ~remote[dst].present
       /\ remote' = [remote EXCEPT ![src] = EmptyRemote, ![dst] = remote[src]]
       /\ extCount' = extCount + 1
       /\ dirty' = TRUE
       /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtRemoteSwap ==
    /\ extCount < MaxExt
    /\ remote["p1"].present /\ remote["p2"].present
    /\ remote' = [remote EXCEPT !["p1"] = remote["p2"], !["p2"] = remote["p1"]]
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, pending, conflictCopies, unsyncExcluded, localIgnored, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

ExtMarkIgnoredAndUnsync(p) ==
    /\ phase = "idle"
    /\ extCount < MaxExt
    /\ ~unsyncExcluded[p]
    /\ local[p].present
    /\ localIgnored' = [localIgnored EXCEPT ![p] = TRUE]
    /\ unsyncExcluded' = [unsyncExcluded EXCEPT ![p] = TRUE]
    /\ extCount' = extCount + 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, phase, planQueue, needsRescan, swapStage, swapJournal, deferredBaseDel, downloadTmp, nextVer, nextID, crashCount, unsyncedLocalVers, protectedUnsync, strandedSwaps>>

-----------------------------------------------------------------------------
(* Daemon Crash and Recovery (models sweepStagingTempFiles on startup) *)

CrashAndRecover ==
    /\ phase = "executing"
    /\ crashCount < MaxCrash
    /\ crashCount' = crashCount + 1
    /\ phase' = "idle"
    /\ planQueue' = << >>
    /\ needsRescan' = TRUE
    /\ dirty' = TRUE
    /\ downloadTmp' = [present |-> FALSE, ver |-> 0]
    \* Leftover .insync-alt.tmp.swap-* staging files are preserved on disk (never wiped!)
    /\ strandedSwaps' = IF swapStage.present THEN strandedSwaps \cup {swapStage.entry.ver} ELSE strandedSwaps
    /\ FinishSwapCleanup
    /\ UNCHANGED <<mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, conflictCopies, unsyncExcluded, localIgnored, nextVer, nextID, extCount, unsyncedLocalVers, protectedUnsync>>

-----------------------------------------------------------------------------
(* Idle Stuttering & Next-State Relation *)

IdleStep ==
    /\ phase = "idle"
    /\ ~dirty /\ ~needsRescan
    /\ pending = {}
    /\ ~HasActionableWork(ComputePlan(mode, policy, backupDelRemote, downloadDelLocal, base, local, remote, pending, unsyncExcluded, localIgnored))
    /\ UNCHANGED vars

EngineStep ==
    \/ StartPass
    \/ StepExecute

ResolveStep ==
    \E c \in pending : \E res \in {"keep_local", "keep_remote", "keep_both"} :
        ResolveConflict(c, res)

ExtStep ==
    \/ \E p \in Paths : ExtLocalCreate(p)
    \/ \E p \in Paths : ExtLocalModify(p)
    \/ \E p \in Paths : ExtLocalDelete(p)
    \/ \E p \in Paths : ExtLocalMove(p)
    \/ ExtLocalSwap
    \/ \E p \in Paths : ExtRemoteCreate(p)
    \/ \E p \in Paths : ExtRemoteModify(p)
    \/ \E p \in Paths : ExtRemoteDelete(p)
    \/ \E p \in Paths : ExtRemoteMove(p)
    \/ ExtRemoteSwap
    \/ \E p \in Paths : ExtMarkIgnoredAndUnsync(p)

Next ==
    \/ EngineStep
    \/ ResolveStep
    \/ ExtStep
    \/ CrashAndRecover
    \/ IdleStep

Spec ==
    Init /\ [][Next]_vars /\ WF_vars(EngineStep) /\ WF_vars(ResolveStep)

-----------------------------------------------------------------------------
(* Safety Invariants *)

TypeOK ==
    /\ mode \in {"two_way", "backup", "download"}
    /\ policy \in {"queue", "auto_rename"}
    /\ backupDelRemote \in BOOLEAN
    /\ downloadDelLocal \in BOOLEAN
    /\ phase \in {"idle", "executing"}
    /\ extCount \in 0..MaxExt
    /\ crashCount \in 0..MaxCrash
    /\ \A p \in Paths :
        /\ local[p].present \in BOOLEAN
        /\ remote[p].present \in BOOLEAN
        /\ base[p].present \in BOOLEAN
        /\ unsyncExcluded[p] \in BOOLEAN
        /\ localIgnored[p] \in BOOLEAN

\* S1: No user-created/edited unsynced local version is ever silently lost.
NoSilentLocalDataLoss ==
    \A v \in unsyncedLocalVers : IsPreservedAnywhere(v)

\* S2: In backup mode, syncd NEVER downloads, renames, or deletes local files.
BackupNeverMutatesLocal ==
    mode = "backup" =>
        \A i \in 1..Len(planQueue) :
            planQueue[i].kind \notin {"download", "delete_local", "move_local", "auto_rename_local"}

\* S3: In backup mode with backup_delete_remote=FALSE, syncd NEVER deletes remote files.
BackupNeverDeletesRemoteWhenDisabled ==
    (mode = "backup" /\ ~backupDelRemote) =>
        \A i \in 1..Len(planQueue) :
            planQueue[i].kind # "delete_remote"

\* S4: Excluded folders containing ignored files are protected and never deleted locally.
UnsyncProtectionHolds ==
    \A p \in Paths :
        (unsyncExcluded[p] /\ localIgnored[p] /\ local[p].present) =>
            \A i \in 1..Len(planQueue) :
                ~(planQueue[i].path = p /\ planQueue[i].kind = "delete_local")

\* S5: No staged swap entry is discarded on crash.
NoOrphanSwapLoss ==
    \A v \in strandedSwaps : IsPreservedAnywhere(v)

\* S6: Backup mode never triggers download/keep_remote; download mode never triggers remote mutations/keep_local.
ConflictResolutionValid ==
    /\ (mode = "backup" =>
            \A i \in 1..Len(planQueue) : planQueue[i].kind # "download")
    /\ (mode = "download" =>
            \A i \in 1..Len(planQueue) : planQueue[i].kind \notin {"upload", "mkdir_remote", "move_remote", "delete_remote", "auto_rename_remote"})

\* S7: In download mode, syncd NEVER uploads, creates remote dirs, renames, or deletes remote files.
DownloadNeverMutatesRemote ==
    mode = "download" =>
        \A i \in 1..Len(planQueue) :
            planQueue[i].kind \notin {"upload", "mkdir_remote", "move_remote", "delete_remote", "auto_rename_remote"}

\* S8: In download mode with download_delete_local=FALSE, syncd NEVER deletes local files
\* (except clean selective-unsync exclusions).
DownloadNeverDeletesLocalWhenDisabled ==
    (mode = "download" /\ ~downloadDelLocal) =>
        \A i \in 1..Len(planQueue) :
            (planQueue[i].kind = "delete_local" => unsyncExcluded[planQueue[i].path])

-----------------------------------------------------------------------------
(* Liveness *)

PathConverged(p) ==
    IF unsyncExcluded[p] THEN
        TRUE
    ELSE IF mode = "two_way" THEN
        /\ local[p].ver = remote[p].ver
        /\ base[p].present = local[p].present
        /\ base[p].ver = local[p].ver
    ELSE IF mode = "backup" THEN
        /\ (local[p].present => (remote[p].present /\ remote[p].ver = local[p].ver /\ base[p].present /\ base[p].ver = local[p].ver))
        /\ ((backupDelRemote /\ ~local[p].present /\ base[p].present) => ~remote[p].present)
    ELSE \* mode = "download"
        /\ (remote[p].present => (local[p].present /\ base[p].present /\ base[p].ver = remote[p].ver))
        /\ (~remote[p].present => ~base[p].present)

Converged ==
    /\ phase = "idle"
    /\ ~needsRescan
    /\ pending = {}
    /\ ~swapStage.present
    /\ \A p \in Paths : PathConverged(p)

EventualConvergence == <>[] Converged

=============================================================================
