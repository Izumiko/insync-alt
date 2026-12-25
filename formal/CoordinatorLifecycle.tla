------------------------ MODULE CoordinatorLifecycle ------------------------
(*
  Formal specification of insync-alt Coordinator, mappingActor, mappingBusy
  serialization, draining cleanup, BatchWriter micro-batch/Flush/Close barrier,
  and runReconcile follow-up rescan trigger handling.

  Set ReenqueueOnRescanCap = FALSE to reproduce the lost-trigger liveness bug
  when maxFollowupRescans is exhausted with needsRescan = TRUE;
  set ReenqueueOnRescanCap = TRUE to verify all safety and liveness properties.
*)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    ControlProcs,          \* e.g. {"ctl1", "ctl2"}
    MaxActors,             \* bound on sequential actor generations
    MaxFS,                 \* bound on external filesystem/remote changes
    MaxRescans,            \* bound on internal needsRescan events (errLocalVanished / stale .gitignore)
    MaxFollowup,           \* models maxFollowupRescans (e.g. 2)
    ReenqueueOnRescanCap   \* FALSE = unfixed runReconcile, TRUE = fixed runReconcile

ASSUME MaxActors \in Nat /\ MaxActors >= 3
ASSUME MaxFS \in Nat /\ MaxFS >= 1
ASSUME MaxRescans \in Nat /\ MaxRescans >= 2
ASSUME MaxFollowup \in Nat /\ MaxFollowup >= 2
ASSUME ReenqueueOnRescanCap \in BOOLEAN

ActorIDs == 1..MaxActors
NO_ACTOR == 0

VARIABLES
    coordState,       \* "running" | "stopping" | "stopped"
    mappingBusy,      \* ControlProcs \cup {"none"}
    activeActor,      \* ActorIDs \cup {NO_ACTOR}
    draining,         \* subset of ActorIDs being stopped
    nextActorID,      \* 1..(MaxActors + 1)
    storeGen,         \* reset generation counter (incremented by ReloadWithReset)
    mappingExists,    \* BOOLEAN (persisted in SQLite)
    mappingPaused,    \* BOOLEAN (persisted in SQLite)

    \* Per-actor state (indexed by ActorIDs)
    actorPhase,       \* "absent"|"idle"|"flushing"|"scanning"|"executing"|"stopped"
    actorGen,         \* storeGen snapshot when actor started
    actorPaused,      \* BOOLEAN
    actorCanceled,    \* BOOLEAN (actorCtx canceled)
    triggerPending,   \* BOOLEAN (triggerCh + pendingWatchEvents / forceTrigger)
    actorPassCount,   \* 0..MaxFollowup
    actorNeedsRescan, \* BOOLEAN
    actorScanEpoch,   \* 0..MaxFS

    \* BatchWriter state
    batchClosed,      \* BOOLEAN
    batchQueue,       \* Seq([kind, actor, gen, epoch, ctlOwner])
    flushDoneCtl,     \* subset of ControlProcs whose Flush barrier committed
    flushDoneActor,   \* subset of ActorIDs whose Flush barrier committed
    committedEpoch,   \* highest epoch safely persisted for current storeGen
    staleWriteSeen,   \* ghost flag: BatchWriter committed an upsert after RemoveMapping or Reset
    writeAfterClose,  \* ghost flag: Enqueue/Commit attempted after BatchWriter.Close

    \* Control-plane state machines
    ctlState,         \* [ControlProcs -> string]
    ctlHoldingActor,  \* [ControlProcs -> ActorIDs \cup {NO_ACTOR}]
    ctlTargetReset,   \* [ControlProcs -> BOOLEAN]

    \* External filesystem / internal rescan state
    fsEpoch,          \* 0..MaxFS
    observedEpoch,    \* 0..MaxFS
    rescanEvents,     \* 0..MaxRescans
    stopWaiters       \* subset of draining/active actors awaited by Stop

vars == <<
    coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
    mappingExists, mappingPaused,
    actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
    actorPassCount, actorNeedsRescan, actorScanEpoch,
    batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
    staleWriteSeen, writeAfterClose,
    ctlState, ctlHoldingActor, ctlTargetReset,
    fsEpoch, observedEpoch, rescanEvents, stopWaiters
>>

-----------------------------------------------------------------------------
(* Initial State *)

Init ==
    /\ coordState = "running"
    /\ mappingBusy = "none"
    /\ activeActor = 1
    /\ draining = {}
    /\ nextActorID = 2
    /\ storeGen = 1
    /\ mappingExists = TRUE
    /\ mappingPaused = FALSE
    /\ actorPhase = [a \in ActorIDs |-> IF a = 1 THEN "idle" ELSE "absent"]
    /\ actorGen = [a \in ActorIDs |-> IF a = 1 THEN 1 ELSE 0]
    /\ actorPaused = [a \in ActorIDs |-> FALSE]
    /\ actorCanceled = [a \in ActorIDs |-> FALSE]
    /\ triggerPending = [a \in ActorIDs |-> TRUE]
    /\ actorPassCount = [a \in ActorIDs |-> 0]
    /\ actorNeedsRescan = [a \in ActorIDs |-> FALSE]
    /\ actorScanEpoch = [a \in ActorIDs |-> 0]
    /\ batchClosed = FALSE
    /\ batchQueue = << >>
    /\ flushDoneCtl = {}
    /\ flushDoneActor = {}
    /\ committedEpoch = 0
    /\ staleWriteSeen = FALSE
    /\ writeAfterClose = FALSE
    /\ ctlState = [c \in ControlProcs |-> "idle"]
    /\ ctlHoldingActor = [c \in ControlProcs |-> NO_ACTOR]
    /\ ctlTargetReset = [c \in ControlProcs |-> FALSE]
    /\ fsEpoch = 1
    /\ observedEpoch = 0
    /\ rescanEvents = 0
    /\ stopWaiters = {}

-----------------------------------------------------------------------------
(* BatchWriter Goroutine (internal/state/batch.go) *)

BatchCommitStep ==
    /\ ~batchClosed
    /\ Len(batchQueue) > 0
    /\ LET op == Head(batchQueue)
           rest == Tail(batchQueue)
       IN
       /\ batchQueue' = rest
       /\ IF op.kind = "flush" THEN
              /\ IF op.ctlOwner # "none" THEN
                     /\ flushDoneCtl' = flushDoneCtl \cup {op.ctlOwner}
                     /\ flushDoneActor' = flushDoneActor
                 ELSE
                     /\ flushDoneActor' = flushDoneActor \cup {op.actor}
                     /\ flushDoneCtl' = flushDoneCtl
              /\ UNCHANGED <<committedEpoch, staleWriteSeen>>
          ELSE \* op.kind = "upsert"
              /\ IF ~mappingExists \/ op.gen < storeGen THEN
                     staleWriteSeen' = TRUE
                 ELSE
                     staleWriteSeen' = staleWriteSeen
              /\ IF op.gen = storeGen /\ op.epoch > committedEpoch THEN
                     committedEpoch' = op.epoch
                 ELSE
                     committedEpoch' = committedEpoch
              /\ flushDoneCtl' = flushDoneCtl
              /\ flushDoneActor' = flushDoneActor
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters, writeAfterClose
       >>

-----------------------------------------------------------------------------
(* Mapping Lifecycle Control Operations (lockMapping + Add/Remove/Reload) *)

AcquireLock(c, startPhase, isReset) ==
    /\ coordState = "running"
    /\ ctlState[c] = "idle"
    /\ mappingBusy = "none"
    /\ mappingBusy' = c
    /\ ctlState' = [ctlState EXCEPT ![c] = startPhase]
    /\ ctlTargetReset' = [ctlTargetReset EXCEPT ![c] = isReset]
    /\ UNCHANGED <<
        coordState, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlHoldingActor,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

StartRemove(c) ==
    /\ activeActor # NO_ACTOR
    /\ AcquireLock(c, "rem_detach", FALSE)

StartReloadReset(c) ==
    /\ activeActor # NO_ACTOR
    /\ nextActorID <= MaxActors
    /\ AcquireLock(c, "rem_detach", TRUE)

StartAdd(c) ==
    /\ activeActor = NO_ACTOR
    /\ nextActorID <= MaxActors
    /\ AcquireLock(c, "add_start", FALSE)

DetachActor(c) ==
    /\ ctlState[c] = "rem_detach"
    /\ IF coordState # "running" THEN
           /\ mappingBusy' = "none"
           /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
           /\ ctlHoldingActor' = [ctlHoldingActor EXCEPT ![c] = NO_ACTOR]
           /\ UNCHANGED <<activeActor, draining, actorCanceled>>
       ELSE IF activeActor = NO_ACTOR THEN
           /\ ctlState' = [ctlState EXCEPT ![c] = "rem_flush"]
           /\ ctlHoldingActor' = [ctlHoldingActor EXCEPT ![c] = NO_ACTOR]
           /\ UNCHANGED <<mappingBusy, activeActor, draining, actorCanceled>>
       ELSE
           LET a == activeActor
           IN
           /\ ctlHoldingActor' = [ctlHoldingActor EXCEPT ![c] = a]
           /\ activeActor' = NO_ACTOR
           /\ draining' = draining \cup {a}
           /\ actorCanceled' = [actorCanceled EXCEPT ![a] = TRUE]
           /\ ctlState' = [ctlState EXCEPT ![c] = "rem_wait_wg"]
           /\ UNCHANGED mappingBusy
    /\ UNCHANGED <<
        coordState, nextActorID, storeGen, mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

WaitActorStopAndFlush(c) ==
    /\ ctlState[c] = "rem_wait_wg"
    /\ LET a == ctlHoldingActor[c]
       IN
       /\ actorPhase[a] = "stopped"
       /\ draining' = draining \ {a}
       /\ IF batchClosed THEN
              \* BatchWriter.Flush safely rejects with ErrBatchWriterClosed; mappingExists is NOT modified.
              /\ ctlState' = [ctlState EXCEPT ![c] = "rem_finish"]
              /\ UNCHANGED batchQueue
          ELSE
              /\ batchQueue' = Append(batchQueue, [kind |-> "flush", actor |-> NO_ACTOR, gen |-> 0, epoch |-> 0, ctlOwner |-> c])
              /\ ctlState' = [ctlState EXCEPT ![c] = "rem_wait_flush"]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen, writeAfterClose,
        ctlHoldingActor, ctlTargetReset, fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

QueueFlushDirect(c) ==
    /\ ctlState[c] = "rem_flush"
    /\ IF batchClosed THEN
           /\ ctlState' = [ctlState EXCEPT ![c] = "rem_finish"]
           /\ UNCHANGED batchQueue
       ELSE
           /\ batchQueue' = Append(batchQueue, [kind |-> "flush", actor |-> NO_ACTOR, gen |-> 0, epoch |-> 0, ctlOwner |-> c])
           /\ ctlState' = [ctlState EXCEPT ![c] = "rem_wait_flush"]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen, writeAfterClose,
        ctlHoldingActor, ctlTargetReset, fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

WaitFlushDone(c) ==
    /\ ctlState[c] = "rem_wait_flush"
    /\ c \in flushDoneCtl
    /\ flushDoneCtl' = flushDoneCtl \ {c}
    /\ IF ctlTargetReset[c] THEN
           /\ ctlState' = [ctlState EXCEPT ![c] = "rel_reset"]
           /\ UNCHANGED mappingExists
       ELSE
           /\ mappingExists' = FALSE
           /\ ctlState' = [ctlState EXCEPT ![c] = "rem_finish"]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneActor, committedEpoch, staleWriteSeen, writeAfterClose,
        ctlHoldingActor, ctlTargetReset, fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

FinishRemove(c) ==
    /\ ctlState[c] = "rem_finish"
    /\ mappingBusy' = "none"
    /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
    /\ ctlHoldingActor' = [ctlHoldingActor EXCEPT ![c] = NO_ACTOR]
    /\ UNCHANGED <<
        coordState, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

ResetMappingAndStart(c) ==
    /\ ctlState[c] = "rel_reset"
    /\ IF coordState # "running" \/ nextActorID > MaxActors THEN
           /\ mappingBusy' = "none"
           /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
           /\ UNCHANGED <<storeGen, committedEpoch, observedEpoch, activeActor, nextActorID, actorPhase, actorGen, actorPaused, actorCanceled, triggerPending, actorPassCount, actorNeedsRescan, actorScanEpoch>>
       ELSE
           LET newA == nextActorID
               newGen == storeGen + 1
           IN
           /\ storeGen' = newGen
           /\ committedEpoch' = 0
           /\ observedEpoch' = 0
           /\ activeActor' = newA
           /\ nextActorID' = nextActorID + 1
           /\ actorPhase' = [actorPhase EXCEPT ![newA] = "idle"]
           /\ actorGen' = [actorGen EXCEPT ![newA] = newGen]
           /\ actorPaused' = [actorPaused EXCEPT ![newA] = mappingPaused]
           /\ actorCanceled' = [actorCanceled EXCEPT ![newA] = FALSE]
           /\ triggerPending' = [triggerPending EXCEPT ![newA] = ~mappingPaused]
           /\ actorPassCount' = [actorPassCount EXCEPT ![newA] = 0]
           /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![newA] = FALSE]
           /\ actorScanEpoch' = [actorScanEpoch EXCEPT ![newA] = 0]
           /\ mappingBusy' = "none"
           /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
    /\ UNCHANGED <<
        coordState, draining, mappingExists, mappingPaused,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor,
        staleWriteSeen, writeAfterClose, ctlHoldingActor, ctlTargetReset,
        fsEpoch, rescanEvents, stopWaiters
       >>

StartMappingAdd(c) ==
    /\ ctlState[c] = "add_start"
    /\ IF coordState # "running" \/ activeActor # NO_ACTOR \/ nextActorID > MaxActors THEN
           /\ mappingBusy' = "none"
           /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
           /\ UNCHANGED <<mappingExists, activeActor, nextActorID, actorPhase, actorGen, actorPaused, actorCanceled, triggerPending, actorPassCount, actorNeedsRescan, actorScanEpoch>>
       ELSE
           LET newA == nextActorID
           IN
           /\ mappingExists' = TRUE
           /\ activeActor' = newA
           /\ nextActorID' = nextActorID + 1
           /\ actorPhase' = [actorPhase EXCEPT ![newA] = "idle"]
           /\ actorGen' = [actorGen EXCEPT ![newA] = storeGen]
           /\ actorPaused' = [actorPaused EXCEPT ![newA] = mappingPaused]
           /\ actorCanceled' = [actorCanceled EXCEPT ![newA] = FALSE]
           /\ triggerPending' = [triggerPending EXCEPT ![newA] = ~mappingPaused]
           /\ actorPassCount' = [actorPassCount EXCEPT ![newA] = 0]
           /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![newA] = FALSE]
           /\ actorScanEpoch' = [actorScanEpoch EXCEPT ![newA] = 0]
           /\ mappingBusy' = "none"
           /\ ctlState' = [ctlState EXCEPT ![c] = "idle"]
    /\ UNCHANGED <<
        coordState, draining, storeGen, mappingPaused,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

-----------------------------------------------------------------------------
(* Coordinator.Stop (internal/engine/coordinator.go) *)

BeginStop ==
    /\ coordState = "running"
    /\ coordState' = "stopping"
    /\ LET targets == (IF activeActor # NO_ACTOR THEN {activeActor} ELSE {}) \cup draining
       IN
       /\ stopWaiters' = targets
       /\ actorCanceled' = [a \in ActorIDs |-> IF a \in targets THEN TRUE ELSE actorCanceled[a]]
       /\ activeActor' = NO_ACTOR
    /\ UNCHANGED <<
        mappingBusy, draining, nextActorID, storeGen, mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents
       >>

FinishStop ==
    /\ coordState = "stopping"
    /\ \A a \in stopWaiters : actorPhase[a] = "stopped"
    /\ Len(batchQueue) = 0
    /\ batchClosed' = TRUE
    /\ coordState' = "stopped"
    /\ draining' = {}
    /\ UNCHANGED <<
        mappingBusy, activeActor, nextActorID, storeGen, mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, triggerPending,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchQueue, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen, writeAfterClose,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

-----------------------------------------------------------------------------
(* Actor Goroutine: runLoop + runReconcile + runSinglePass *)

ActorExitOnCancel(a) ==
    /\ actorPhase[a] \in {"idle", "flushing", "scanning", "executing"}
    /\ actorCanceled[a]
    /\ actorPhase' = [actorPhase EXCEPT ![a] = "stopped"]
    /\ triggerPending' = [triggerPending EXCEPT ![a] = FALSE]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, actorPassCount, actorNeedsRescan,
        actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

ActorStartPassFromTrigger(a) ==
    /\ actorPhase[a] = "idle"
    /\ ~actorCanceled[a]
    /\ ~actorPaused[a]
    /\ triggerPending[a]
    /\ IF batchClosed THEN
           /\ writeAfterClose' = TRUE
           /\ UNCHANGED <<actorPhase, actorPassCount, actorNeedsRescan, batchQueue>>
       ELSE
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "flushing"]
           /\ actorPassCount' = [actorPassCount EXCEPT ![a] = 0]
           /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![a] = FALSE]
           /\ batchQueue' = Append(batchQueue, [kind |-> "flush", actor |-> a, gen |-> actorGen[a], epoch |-> 0, ctlOwner |-> "none"])
           /\ UNCHANGED writeAfterClose
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, triggerPending, actorScanEpoch,
        batchClosed, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

ActorWaitPreFlushAndScan(a) ==
    /\ actorPhase[a] = "flushing"
    /\ ~actorCanceled[a]
    /\ a \in flushDoneActor
    /\ flushDoneActor' = flushDoneActor \ {a}
    /\ IF actorPaused[a] THEN
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "idle"]
           /\ UNCHANGED <<triggerPending, actorScanEpoch>>
       ELSE
           \* drainTrigger() then ScanLocalTree reading fsEpoch
           /\ triggerPending' = [triggerPending EXCEPT ![a] = FALSE]
           /\ actorScanEpoch' = [actorScanEpoch EXCEPT ![a] = fsEpoch]
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "scanning"]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, actorPassCount, actorNeedsRescan,
        batchClosed, batchQueue, flushDoneCtl, committedEpoch, staleWriteSeen, writeAfterClose,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

ActorPlanAndEnterExecute(a) ==
    /\ actorPhase[a] = "scanning"
    /\ ~actorCanceled[a]
    /\ actorPhase' = [actorPhase EXCEPT ![a] = "executing"]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, triggerPending, actorPassCount,
        actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

\* Execute either finishes cleanly (and enqueues Base upsert) OR encounters
\* errLocalVanished / stale .gitignore (sets needsRescan = TRUE, bumps rescanEvents).
ActorFinishExecuteClean(a) ==
    /\ actorPhase[a] = "executing"
    /\ ~actorCanceled[a]
    /\ IF batchClosed THEN
           /\ writeAfterClose' = TRUE
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "idle"]
           /\ UNCHANGED <<batchQueue, observedEpoch, actorPassCount, actorNeedsRescan, triggerPending>>
       ELSE
           /\ batchQueue' = Append(batchQueue, [kind |-> "upsert", actor |-> a, gen |-> actorGen[a], epoch |-> actorScanEpoch[a], ctlOwner |-> "none"])
           /\ IF actorScanEpoch[a] > observedEpoch /\ actorGen[a] = storeGen THEN
                  observedEpoch' = actorScanEpoch[a]
              ELSE
                  observedEpoch' = observedEpoch
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "idle"]
           /\ actorPassCount' = [actorPassCount EXCEPT ![a] = 0]
           /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![a] = FALSE]
           /\ UNCHANGED <<writeAfterClose, triggerPending>>
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, actorScanEpoch,
        batchClosed, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, rescanEvents, stopWaiters
       >>

ActorFinishExecuteNeedsRescan(a) ==
    /\ actorPhase[a] = "executing"
    /\ ~actorCanceled[a]
    /\ rescanEvents < MaxRescans
    /\ rescanEvents' = rescanEvents + 1
    /\ LET nextPass == actorPassCount[a] + 1
       IN
       IF nextPass < MaxFollowup THEN
           \* Follow-up pass inside runReconcile loop
           IF batchClosed THEN
               /\ writeAfterClose' = TRUE
               /\ actorPhase' = [actorPhase EXCEPT ![a] = "idle"]
               /\ UNCHANGED <<batchQueue, actorPassCount, actorNeedsRescan, triggerPending>>
           ELSE
               /\ actorPassCount' = [actorPassCount EXCEPT ![a] = nextPass]
               /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![a] = FALSE]
               /\ actorPhase' = [actorPhase EXCEPT ![a] = "flushing"]
               /\ batchQueue' = Append(batchQueue, [kind |-> "flush", actor |-> a, gen |-> actorGen[a], epoch |-> 0, ctlOwner |-> "none"])
               /\ UNCHANGED <<writeAfterClose, triggerPending>>
       ELSE
           \* Reached maxFollowupRescans with needsRescan = TRUE!
           /\ actorPhase' = [actorPhase EXCEPT ![a] = "idle"]
           /\ actorPassCount' = [actorPassCount EXCEPT ![a] = 0]
           /\ actorNeedsRescan' = [actorNeedsRescan EXCEPT ![a] = TRUE]
           /\ triggerPending' = [triggerPending EXCEPT ![a] = IF ReenqueueOnRescanCap THEN TRUE ELSE triggerPending[a]]
           /\ UNCHANGED <<batchQueue, writeAfterClose>>
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorGen, actorPaused, actorCanceled, actorScanEpoch,
        batchClosed, flushDoneCtl, flushDoneActor, committedEpoch, staleWriteSeen,
        ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, stopWaiters
       >>

-----------------------------------------------------------------------------
(* Pause / Resume Commands & External FS Changes *)

PauseActor(a) ==
    /\ coordState = "running"
    /\ a = activeActor
    /\ actorPhase[a] = "idle"
    /\ ~actorPaused[a]
    /\ ~actorCanceled[a]
    /\ actorPaused' = [actorPaused EXCEPT ![a] = TRUE]
    /\ mappingPaused' = TRUE
    /\ triggerPending' = [triggerPending EXCEPT ![a] = FALSE]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, actorPhase, actorGen, actorCanceled,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

ResumeActor(a) ==
    /\ coordState = "running"
    /\ a = activeActor
    /\ actorPhase[a] = "idle"
    /\ actorPaused[a]
    /\ ~actorCanceled[a]
    /\ actorPaused' = [actorPaused EXCEPT ![a] = FALSE]
    /\ mappingPaused' = FALSE
    /\ triggerPending' = [triggerPending EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, actorPhase, actorGen, actorCanceled,
        actorPassCount, actorNeedsRescan, actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        fsEpoch, observedEpoch, rescanEvents, stopWaiters
       >>

FSChange ==
    /\ coordState = "running"
    /\ fsEpoch < MaxFS
    /\ fsEpoch' = fsEpoch + 1
    /\ IF activeActor # NO_ACTOR /\ ~actorCanceled[activeActor] /\ ~actorPaused[activeActor] THEN
           triggerPending' = [triggerPending EXCEPT ![activeActor] = TRUE]
       ELSE
           triggerPending' = triggerPending
    /\ UNCHANGED <<
        coordState, mappingBusy, activeActor, draining, nextActorID, storeGen,
        mappingExists, mappingPaused,
        actorPhase, actorGen, actorPaused, actorCanceled, actorPassCount, actorNeedsRescan,
        actorScanEpoch,
        batchClosed, batchQueue, flushDoneCtl, flushDoneActor, committedEpoch,
        staleWriteSeen, writeAfterClose, ctlState, ctlHoldingActor, ctlTargetReset,
        observedEpoch, rescanEvents, stopWaiters
       >>

IdleDone ==
    /\ coordState = "stopped"
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
(* Next-State Relation & Specification *)

ProgressActions ==
    \/ BatchCommitStep
    \/ \E c \in ControlProcs :
        \/ DetachActor(c)
        \/ WaitActorStopAndFlush(c)
        \/ QueueFlushDirect(c)
        \/ WaitFlushDone(c)
        \/ FinishRemove(c)
        \/ ResetMappingAndStart(c)
        \/ StartMappingAdd(c)
    \/ FinishStop
    \/ \E a \in ActorIDs :
        \/ ActorExitOnCancel(a)
        \/ ActorStartPassFromTrigger(a)
        \/ ActorWaitPreFlushAndScan(a)
        \/ ActorPlanAndEnterExecute(a)
        \/ ActorFinishExecuteClean(a)
        \/ ActorFinishExecuteNeedsRescan(a)

OptionalControl ==
    \/ \E c \in ControlProcs :
        \/ StartRemove(c)
        \/ StartReloadReset(c)
        \/ StartAdd(c)
    \/ BeginStop
    \/ \E a \in ActorIDs :
        \/ PauseActor(a)
        \/ ResumeActor(a)
    \/ FSChange

Next ==
    \/ ProgressActions
    \/ OptionalControl
    \/ IdleDone

Spec ==
    Init /\ [][Next]_vars /\ WF_vars(ProgressActions)

-----------------------------------------------------------------------------
(* Safety Invariants *)

TypeOK ==
    /\ coordState \in {"running", "stopping", "stopped"}
    /\ mappingBusy \in (ControlProcs \cup {"none"})
    /\ activeActor \in (ActorIDs \cup {NO_ACTOR})
    /\ draining \subseteq ActorIDs
    /\ batchClosed \in BOOLEAN
    /\ staleWriteSeen \in BOOLEAN
    /\ writeAfterClose \in BOOLEAN

\* S1: At most one non-draining active actor exists at any time, and never while draining.
SingleActorPerMapping ==
    activeActor = NO_ACTOR \/ activeActor \notin draining

\* S2: No BatchWriter enqueue or commit occurs after BatchWriter.Close.
NoWriteAfterBatchClose == ~writeAfterClose

\* S3: No stale pre-reset or post-delete BatchWriter commit occurs.
NoStaleWriteAfterRemoveOrReset == ~staleWriteSeen

\* S4: Stopped coordinator never resurrects active actors or leaves draining actors alive.
NoDrainingResurrection ==
    coordState = "stopped" =>
        /\ activeActor = NO_ACTOR
        /\ draining = {}
        /\ \A a \in ActorIDs : actorPhase[a] \in {"absent", "stopped"}

-----------------------------------------------------------------------------
(* Liveness *)

\* L1: An unpaused active mapping with pending filesystem changes eventually
\* reconciles and observes fsEpoch (unless paused, removed, or stopped).
NoLostTriggerOnIdle ==
    [](
        (coordState = "running" /\ activeActor # NO_ACTOR /\ ~actorPaused[activeActor] /\ fsEpoch > observedEpoch)
        => <> (coordState # "running" \/ activeActor = NO_ACTOR \/ actorPaused[activeActor] \/ observedEpoch = fsEpoch)
    )

=============================================================================
