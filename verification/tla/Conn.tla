---------------------------- MODULE Conn ----------------------------
(***************************************************************************)
(* The concurrency protocol between pgflowrs/asyncapi.py `_ConnState` and   *)
(* the engine handle (`ffi_conn_*` in engine/src/lib.rs, `sio::Core`).      *)
(*                                                                          *)
(* One connection, one pool slot, several tasks, an asyncio transport, a    *)
(* server, and the executor thread that renders deferred results.           *)
(* Every action is ONE uninterrupted piece of event-loop code (asyncio is   *)
(* single threaded: the code between two awaits is atomic) except the       *)
(* worker thread, which runs concurrently with the loop.                    *)
(*                                                                          *)
(* The behaviour switches (CONSTANTS) select the as-shipped design or a     *)
(* seeded bug; see verification/README.md for the table.                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  Tasks,          \* the tasks that use / close the connection
  MaxStmt,        \* statements (incl. the ROLLBACK close() sends) per run
  MaxCancel,      \* cancellations per run
  \* --- behaviour switches: the shipped design is the first value of each ---
  Drain,              \* TRUE: exec_query drains an abandoned statement (_drain)
  GuardData,          \* TRUE: data_received/connection_lost test `handle is not None`
  ClearHandle,        \* TRUE: close() sets self.handle = None before ffi_conn_free
  EngineRefuses,      \* TRUE: ffi_conn_submit refuses a 2nd statement ("already in flight")
  RenderWaits,        \* TRUE: exec_query awaits self.rendering before submitting
  LateCallbacks,      \* TRUE: the transport may still call data_received after close()
  RenderCopies,       \* fix: the render thread returns bytes, not a view of FfiConn.hold
  RenderChecksHandle, \* fix: _render raises InterfaceError when self.handle is None
  DrainLoop,          \* fix: _drain waits on the live self.fut (never replaces it) and rechecks
  CheckFut,           \* TRUE: `_after` resolves self.fut only `if not fut.done()`
  PinWait,            \* fix: a new statement waits while another task's result view is still to be parsed
  FailInflightOnClose,\* fix: close() fails the statement awaiting its reply
  FreeWhenUnpinned,   \* fix: close() frees the handle only when no render thread
                      \*      runs and no result view is still to be parsed
  AllowDrop           \* TRUE: the connection can drop at any point

MaxFut == 2 * MaxStmt

VARIABLES
  \* ---- Python `_ConnState` ----
  pyH,        \* "set" | "none"            self.handle
  closed,     \* BOOL                      self.closed
  inTxn,      \* BOOL                      self.in_transaction
  failedPy,   \* BOOL                      self.failed
  transport,  \* "open" | "closed" | "none"  self.transport (closed = we called close())
  inflight,   \* BOOL                      self.inflight
  curFut,     \* 0 | fut id                self.fut
  rend,       \* BOOL                      self.rendering is not None
  \* futures: id -> state / who it was created for (0 = a _drain future) / value
  futSt, futOwn, futVal, futView, futDef,
  nextFut, nextStmt, st, deliv,
  \* ---- engine handle (FfiConn / Core) ----
  heap,       \* "live" | "freed"
  freeCnt,    \* number of ffi_conn_free calls
  freePend,   \* a deferred free is waiting (fix only)
  eng,        \* "Ready" | "Failed"        sio::Core.state
  pq,         \* statements the engine runs (FfiConn.pending): at most 1 if it refuses
  phase,      \* 1 = Parse/Describe reply awaited, 2 = Bind/Execute reply awaited
  holdId,     \* the statement whose envelope FfiConn.hold holds (a view's target)
  defStmt,    \* the statement whose rows FfiConn.deferred holds (0 = none)
  wk,         \* the executor thread running ffi_conn_finish: "idle"|"running"|"finished"
  wkStmt,
  \* ---- network ----
  toSrv, net, dropped, dropsLeft,
  \* ---- pool and tasks ----
  owner, pc, stm, tf, raw, rawView, canc, kind, retpc, cancels,
  \* ---- sticky violation flags ----
  viol

pyVars  == <<pyH, closed, inTxn, failedPy, transport, inflight, curFut, rend>>
futVars == <<futSt, futOwn, futVal, futView, futDef, nextFut, nextStmt, st, deliv>>
engVars == <<heap, freeCnt, freePend, eng, pq, phase, holdId, defStmt, wk, wkStmt>>
netVars == <<toSrv, net, dropped, dropsLeft>>
taskVars == <<owner, pc, stm, tf, raw, rawView, canc, kind, retpc, cancels>>
vars == <<pyVars, futVars, engVars, netVars, taskVars, viol>>

AwaitPcs == {"e1w", "e2w", "e2y", "e5", "e6w"}

----------------------------------------------------------------------------
TypeOK ==
  /\ pyH \in {"set", "none"} /\ transport \in {"open", "closed", "none"}
  /\ heap \in {"live", "freed"} /\ eng \in {"Ready", "Failed"}
  /\ wk \in {"idle", "running", "finished"}
  /\ Len(pq) <= MaxStmt

Init ==
  /\ pyH = "set" /\ closed = FALSE /\ inTxn = FALSE /\ failedPy = FALSE
  /\ transport = "open" /\ inflight = FALSE /\ curFut = 0 /\ rend = FALSE
  /\ futSt = [f \in 1..MaxFut |-> "unused"]
  /\ futOwn = [f \in 1..MaxFut |-> 0]
  /\ futVal = [f \in 1..MaxFut |-> 0]
  /\ futView = [f \in 1..MaxFut |-> FALSE]
  /\ futDef = [f \in 1..MaxFut |-> FALSE]
  /\ nextFut = 0 /\ nextStmt = 0
  /\ st = [s \in 1..MaxStmt |-> "none"]
  /\ deliv = [s \in 1..MaxStmt |-> 0]
  /\ heap = "live" /\ freeCnt = 0 /\ freePend = FALSE /\ eng = "Ready"
  /\ pq = <<>> /\ phase = 1 /\ holdId = 0 /\ defStmt = 0
  /\ wk = "idle" /\ wkStmt = 0
  /\ toSrv = {} /\ net = <<>> /\ dropped = FALSE
  /\ dropsLeft = IF AllowDrop THEN 1 ELSE 0
  /\ owner = "none"
  /\ pc = [t \in Tasks |-> "idle"]
  /\ stm = [t \in Tasks |-> 0] /\ tf = [t \in Tasks |-> 0] /\ raw = [t \in Tasks |-> 0]
  /\ rawView = [t \in Tasks |-> FALSE] /\ canc = [t \in Tasks |-> FALSE]
  /\ kind = [t \in Tasks |-> "stmt"] /\ retpc = [t \in Tasks |-> "idle"]
  /\ cancels = 0
  /\ viol = {}

\* flag `name` when `cond`
Flag(cond, name) == IF cond THEN {name} ELSE {}
\* an engine call on a freed handle
Touch == Flag(heap = "freed", "UAF")

\* A request unit written to the transport reaches the server only if it is open.
Emit(u) == toSrv' = IF transport = "open" THEN toSrv \cup {u} ELSE toSrv

----------------------------------------------------------------------------
(* `_after` saw the result bit for statement s: ffi_conn_result, then resolve *)
(* self.fut (if it is still pending) with the envelope.                      *)
AfterResult(s, extra) ==
  /\ \E v \in BOOLEAN, d \in BOOLEAN :
       /\ holdId' = s
       /\ defStmt' = IF d THEN s ELSE defStmt
       /\ inflight' = FALSE
       /\ curFut' = 0
       /\ deliv' = [deliv EXCEPT ![s] = @ + 1]
       /\ IF curFut # 0 /\ futSt[curFut] = "pending"
          THEN /\ futSt'   = [futSt   EXCEPT ![curFut] = "done"]
               /\ futVal'  = [futVal  EXCEPT ![curFut] = s]
               /\ futView' = [futView EXCEPT ![curFut] = v /\ ~d]
               /\ futDef'  = [futDef  EXCEPT ![curFut] = d]
               /\ viol' = viol \cup extra
                    \cup Flag(futOwn[curFut] \notin {0, s}, "StaleDelivery")
                    \cup Flag(deliv[s] >= 1, "DoubleDelivery")
          ELSE /\ UNCHANGED <<futSt, futVal, futView, futDef>>
               /\ viol' = viol \cup extra \cup Flag(deliv[s] >= 1, "DoubleDelivery")
                    \cup Flag(~CheckFut /\ curFut # 0, "SetResultOnDoneFuture")

\* a task's await was cancelled / its statement ended
CancelTask(t) ==
  /\ st' = [st EXCEPT ![stm[t]] = "cancelled"]
  /\ canc' = [canc EXCEPT ![t] = FALSE]
  /\ pc' = [pc EXCEPT ![t] = IF kind[t] = "stmt" THEN "rel" ELSE "c3"]

FinishTask(t) ==
  /\ st' = [st EXCEPT ![stm[t]] = "done"]
  /\ pc' = [pc EXCEPT ![t] = IF kind[t] = "stmt" THEN "held" ELSE "c3"]

----------------------------------------------------------------------------
(*                              POOL / TASKS                                *)

Acquire(t) ==
  /\ pc[t] = "idle" /\ owner = "none"
  /\ owner' = t /\ pc' = [pc EXCEPT ![t] = "held"]
  /\ UNCHANGED <<pyVars, futVars, engVars, netVars, viol, stm, tf, raw, rawView, canc, kind, retpc, cancels>>

\* `async with pool.acquire()` exit: the owner is done (Release), or its statement was
\* cancelled and the exit runs at once (Rel)
Release(t) ==
  /\ pc[t] = "held" /\ owner = t
  /\ owner' = "none" /\ pc' = [pc EXCEPT ![t] = "idle"]
  /\ UNCHANGED <<pyVars, futVars, engVars, netVars, viol, stm, tf, raw, rawView, canc, kind, retpc, cancels>>

Rel(t) ==
  /\ pc[t] = "rel" /\ owner = t
  /\ owner' = "none" /\ pc' = [pc EXCEPT ![t] = "idle"]
  /\ UNCHANGED <<pyVars, futVars, engVars, netVars, viol, stm, tf, raw, rawView, canc, kind, retpc, cancels>>

\* cursor.execute -> exec_query; AsyncConnection._state_for_call rejects a closed conn
StartStmt(t) ==
  /\ pc[t] = "held" /\ owner = t /\ ~closed /\ nextStmt < MaxStmt
  /\ nextStmt' = nextStmt + 1
  /\ stm' = [stm EXCEPT ![t] = nextStmt + 1]
  /\ st' = [st EXCEPT ![nextStmt + 1] = "active"]
  /\ kind' = [kind EXCEPT ![t] = "stmt"]
  /\ pc' = [pc EXCEPT ![t] = "e1"]
  /\ \E b \in BOOLEAN : inTxn' = (inTxn \/ b)         \* begin_needed
  /\ UNCHANGED <<pyH, closed, failedPy, transport, inflight, curFut, rend, futSt, futOwn, futVal,
                 futView, futDef, nextFut, deliv, engVars, netVars, owner, tf, raw, rawView,
                 canc, retpc, cancels, viol>>

\* Everything outside the footprint of Submit, other than rend and canc.
R3 == <<pyH, closed, inTxn, failedPy, transport, futVal, futView, futDef, nextStmt, deliv, heap, freeCnt,
        freePend, eng, wk, wkStmt, net, dropped, dropsLeft, owner, stm, raw, rawView, kind, retpc, cancels>>

\* The code of exec_query after its last possible await, up to the next one:
\*     handle = self.handle ; raise if None
\*     status = ffi_conn_submit(...) ; _flush()
\*     result at once -> parse        |  else inflight = True; fut = create_future(); await fut
Submit(t) ==
  IF pyH = "none"
  THEN \* InterfaceError("connection is closed")
       /\ FinishTask(t)
       /\ UNCHANGED <<holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf>>
  ELSE
    LET s == stm[t]
        overlap == pq # <<>> /\ EngineRefuses
        race == wk = "running"      \* submit writes FfiConn.deferred, finish reads it
    IN IF overlap \/ eng = "Failed"
       THEN \* the envelope is ready at once: ffi_conn_result, parse
            /\ holdId' = s
            /\ defStmt' = IF overlap THEN defStmt ELSE 0
            /\ viol' = viol \cup Touch \cup Flag(overlap, "OverlapSubmit") \cup Flag(race, "RaceSubmit")
            /\ FinishTask(t)
            /\ UNCHANGED <<pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf>>
       ELSE \* queued; the out bytes are flushed; wait on a new future
            /\ nextFut < MaxFut
            /\ pq' = Append(pq, s)
            /\ phase' = IF pq = <<>> THEN 1 ELSE phase
            /\ IF pq = <<>> THEN Emit(<<s, 1>>) ELSE UNCHANGED toSrv
            /\ defStmt' = 0                     \* submit clears FfiConn.deferred
            /\ inflight' = TRUE
            /\ nextFut' = nextFut + 1
            /\ futSt'  = [futSt  EXCEPT ![nextFut + 1] = "pending"]
            /\ futOwn' = [futOwn EXCEPT ![nextFut + 1] = s]
            /\ curFut' = nextFut + 1
            /\ tf' = [tf EXCEPT ![t] = nextFut + 1]
            /\ pc' = [pc EXCEPT ![t] = "e5"]
            /\ viol' = viol \cup Touch \cup Flag(race, "RaceSubmit")
            /\ UNCHANGED <<st, holdId>>

\* `if self.inflight: await self._drain()`, then Submit.
\* Shipped _drain: self.fut = create_future(); await it (replacing whatever was there).
\* Fixed _drain:   wait on the live self.fut, create one only if it is not pending.
Drain1(t) ==
  IF DrainLoop /\ curFut # 0 /\ futSt[curFut] = "pending"
  THEN /\ tf' = [tf EXCEPT ![t] = curFut]
       /\ pc' = [pc EXCEPT ![t] = "e2w"]
       /\ UNCHANGED <<st, holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut>>
  ELSE /\ nextFut < MaxFut
       /\ nextFut' = nextFut + 1
       /\ futSt'  = [futSt  EXCEPT ![nextFut + 1] = "pending"]
       /\ futOwn' = [futOwn EXCEPT ![nextFut + 1] = 0]
       /\ curFut' = nextFut + 1
       /\ tf' = [tf EXCEPT ![t] = nextFut + 1]
       /\ pc' = [pc EXCEPT ![t] = "e2w"]
       /\ viol' = viol \cup Flag(curFut # 0 /\ futSt[curFut] = "pending", "OrphanedFuture")
       /\ UNCHANGED <<st, holdId, defStmt, pq, phase, toSrv, inflight>>

\* some task's result needs the handle (a view of FfiConn.hold, or rows deferred to a render) and is delivered but not yet taken
ViewPinned == \E t \in Tasks : pc[t] = "e5" /\ futSt[tf[t]] = "done" /\ (futView[tf[t]] \/ futDef[tf[t]])

Do2(t) == IF inflight /\ Drain THEN Drain1(t) ELSE Submit(t)

\* park at pc, nothing else changes
Park(t, where) ==
  /\ pc' = [pc EXCEPT ![t] = where]
  /\ UNCHANGED <<st, holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf>>

\* What exec_query does at the top / after each wait.
\* Shipped: wait for the render (once), then drain (once), then submit.
\* Fixed (DrainLoop): one loop that waits until no render runs, nothing is in flight and no
\* result view is outstanding, re-checking after every wake-up.
Dispatch(t, r) ==
  IF r /\ RenderWaits THEN Park(t, "e1w")
  ELSE IF ~DrainLoop THEN Do2(t)
  ELSE IF inflight /\ Drain THEN Drain1(t)
  ELSE IF PinWait /\ ViewPinned THEN Park(t, "e2y")
  ELSE Submit(t)

\* after the drain wakes: shipped code submits at once; the fixed one re-dispatches
Do2Again(t) == IF DrainLoop THEN Dispatch(t, rend) ELSE Submit(t)

\* `if self.rendering is not None: await asyncio.wait([self.rendering])`
E1(t) ==
  /\ pc[t] = "e1"
  /\ Dispatch(t, rend)
  /\ UNCHANGED <<rend, canc, R3>>

E1W(t) ==
  /\ pc[t] = "e1w" /\ (wk = "finished" \/ canc[t])
  /\ IF canc[t]
     THEN /\ CancelTask(t)
          /\ UNCHANGED <<holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf, rend>>
     ELSE /\ rend' = FALSE /\ Dispatch(t, FALSE) /\ UNCHANGED canc
  /\ UNCHANGED R3

E2W(t) ==
  /\ pc[t] = "e2w" /\ (futSt[tf[t]] \in {"done", "err", "cancelled"} \/ canc[t])
  /\ IF canc[t]
     THEN /\ CancelTask(t)
          /\ UNCHANGED <<holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf>>
     ELSE /\ Do2Again(t) /\ UNCHANGED canc
  /\ UNCHANGED <<rend, R3>>

E2Y(t) ==
  /\ pc[t] = "e2y"
  /\ IF canc[t]
     THEN /\ CancelTask(t)
          /\ UNCHANGED <<holdId, defStmt, viol, pq, phase, toSrv, inflight, nextFut, futSt, futOwn, curFut, tf>>
     ELSE /\ Dispatch(t, rend) /\ UNCHANGED canc
  /\ UNCHANGED <<rend, R3>>

\* `raw = await fut` returned (or was cancelled / failed)
Resume(t) ==
  /\ pc[t] = "e5" /\ (futSt[tf[t]] \in {"done", "err", "cancelled"} \/ canc[t])
  /\ LET f == tf[t] IN
     IF canc[t] \/ futSt[f] = "cancelled"
     THEN /\ CancelTask(t)
          /\ UNCHANGED <<wk, wkStmt, rend, raw, rawView, viol>>
     ELSE IF futSt[f] = "err"
     THEN /\ FinishTask(t)           \* InterfaceError raised to the caller
          /\ UNCHANGED <<wk, wkStmt, rend, raw, rawView, canc, viol>>
     ELSE IF futDef[f] /\ pyH = "none" /\ RenderChecksHandle
     THEN /\ FinishTask(t)           \* InterfaceError("connection is closed")
          /\ UNCHANGED <<wk, wkStmt, rend, raw, rawView, canc, viol>>
     ELSE IF futDef[f]
     THEN \* `_render`: run_in_executor(_finish, lib, self.handle) and shield-await it
          /\ wk' = "running" /\ wkStmt' = futVal[f] /\ rend' = TRUE
          /\ raw' = [raw EXCEPT ![t] = futVal[f]]
          /\ \E v \in BOOLEAN : rawView' = [rawView EXCEPT ![t] = v /\ ~RenderCopies]
          /\ pc' = [pc EXCEPT ![t] = "e6w"]
          /\ viol' = viol \cup Flag(pyH = "none", "NullHandle")   \* ffi_conn_finish(NULL)
          /\ UNCHANGED <<st, canc>>
     ELSE \* _parse(raw): a view must still point at live memory holding this envelope
          /\ viol' = viol \cup Flag(futView[f] /\ (heap = "freed" \/ holdId # futVal[f]), "DanglingView")
          /\ FinishTask(t)
          /\ UNCHANGED <<wk, wkStmt, rend, raw, rawView, canc>>
  /\ UNCHANGED <<pyH, closed, inTxn, failedPy, transport, inflight, curFut, heap, freeCnt, freePend,
                 eng, pq, phase, holdId, defStmt, netVars, owner, stm, tf, kind, retpc, cancels>>
  /\ UNCHANGED <<futSt, futOwn, futVal, futView, futDef, nextFut, nextStmt, deliv>>

\* `raw = await asyncio.shield(job)` of _render
E6W(t) ==
  /\ pc[t] = "e6w" /\ (wk = "finished" \/ canc[t])
  /\ IF canc[t]
     THEN /\ CancelTask(t) /\ UNCHANGED <<rend, viol>>
     ELSE /\ rend' = FALSE
          /\ viol' = viol \cup Flag(rawView[t] /\ (heap = "freed" \/ holdId # raw[t]), "DanglingView")
          /\ FinishTask(t) /\ UNCHANGED canc
  /\ UNCHANGED <<pyH, closed, inTxn, failedPy, transport, inflight, curFut, heap, freeCnt, freePend, eng, pq,
                 phase, holdId, defStmt, wk, wkStmt, netVars, owner, stm, tf, raw, rawView, kind, retpc, cancels>>
  /\ UNCHANGED <<futSt, futOwn, futVal, futView, futDef, nextFut, nextStmt, deliv>>

\* Task.cancel(): the awaited future is cancelled if still pending
\* (asyncio.wait / shield do not cancel what they wait on)
CancelAwait(t) ==
  /\ cancels < MaxCancel /\ pc[t] \in AwaitPcs /\ ~canc[t]
  /\ cancels' = cancels + 1
  /\ canc' = [canc EXCEPT ![t] = TRUE]
  /\ IF (pc[t] = "e5" \/ (pc[t] = "e2w" /\ ~DrainLoop)) /\ futSt[tf[t]] = "pending"
     THEN futSt' = [futSt EXCEPT ![tf[t]] = "cancelled"]
     ELSE UNCHANGED futSt
  /\ UNCHANGED <<pyVars, futOwn, futVal, futView, futDef, nextFut, nextStmt, st, deliv, engVars, netVars,
                 owner, pc, stm, tf, raw, rawView, kind, retpc, viol>>

----------------------------------------------------------------------------
(*                              close()                                     *)

StartClose(t) ==
  /\ pc[t] \in {"idle", "held"} /\ ~closed /\ (owner = t \/ pc[t] = "idle")
  /\ closed' = TRUE
  /\ retpc' = [retpc EXCEPT ![t] = pc[t]]
  /\ IF inTxn /\ nextStmt < MaxStmt
     THEN \* in_transaction: `await self.exec_query("ROLLBACK")`
          /\ inTxn' = FALSE
          /\ nextStmt' = nextStmt + 1
          /\ stm' = [stm EXCEPT ![t] = nextStmt + 1]
          /\ st' = [st EXCEPT ![nextStmt + 1] = "active"]
          /\ kind' = [kind EXCEPT ![t] = "rollback"]
          /\ pc' = [pc EXCEPT ![t] = "e1"]
     ELSE /\ pc' = [pc EXCEPT ![t] = "c3"]
          /\ UNCHANGED <<inTxn, nextStmt, stm, st, kind>>
  /\ UNCHANGED <<pyH, failedPy, transport, inflight, curFut, rend, futSt, futOwn, futVal, futView, futDef,
                 nextFut, deliv, engVars, netVars, owner, tf, raw, rawView, canc, cancels, viol>>

\* the `finally:` of close()
C3(t) ==
  /\ pc[t] = "c3"
  /\ pc' = [pc EXCEPT ![t] = retpc[t]]
  /\ IF pyH = "none"
     THEN UNCHANGED <<pyH, transport, curFut, futSt, heap, freeCnt, freePend, wk, viol, toSrv, inflight, holdId>>
     ELSE
       /\ \* terminate + flush + transport.close()
          transport' = IF transport = "none" THEN "none" ELSE "closed"
       /\ pyH' = IF ClearHandle THEN "none" ELSE "set"
       \* a statement still awaiting its reply: the fix fails it, the shipped code orphans it
       /\ IF FailInflightOnClose
          THEN /\ futSt' = IF curFut # 0 /\ futSt[curFut] = "pending"
                           THEN [futSt EXCEPT ![curFut] = "err"] ELSE futSt
               /\ curFut' = 0 /\ inflight' = FALSE
          ELSE UNCHANGED <<futSt, curFut, inflight>>
       /\ IF FreeWhenUnpinned
          THEN /\ freePend' = TRUE
               /\ UNCHANGED <<heap, freeCnt, viol>>
          ELSE /\ heap' = "freed" /\ freeCnt' = freeCnt + 1
               /\ freePend' = freePend
               /\ viol' = viol \cup Touch \cup Flag(freeCnt >= 1, "DoubleFree")
                              \cup Flag(wk = "running", "FreeWhileRender")
       /\ UNCHANGED <<wk, toSrv, holdId>>
  /\ UNCHANGED <<closed, inTxn, failedPy, rend, futOwn, futVal, futView, futDef, nextFut, nextStmt, st, deliv,
                 eng, pq, phase, defStmt, wkStmt, net, dropped, dropsLeft, owner, stm, tf, raw, rawView,
                 canc, kind, retpc, cancels>>

\* fix only: free once nobody uses the engine's buffers any more
Pinned == wk = "running" \/ ViewPinned
DeferredFree ==
  /\ freePend /\ ~Pinned
  /\ heap' = "freed" /\ freeCnt' = freeCnt + 1 /\ freePend' = FALSE
  /\ viol' = viol \cup Flag(freeCnt >= 1, "DoubleFree")
  /\ UNCHANGED <<pyVars, futVars, eng, pq, phase, holdId, defStmt, wk, wkStmt, netVars, taskVars>>

----------------------------------------------------------------------------
(*                  network, transport callbacks, worker                    *)

ServerStep ==
  /\ ~dropped /\ toSrv # {}
  /\ \E u \in toSrv, split \in BOOLEAN :
       /\ toSrv' = toSrv \ {u}
       /\ net' = net \o (IF split THEN <<[s |-> u[1], ph |-> u[2], last |-> FALSE],
                                         [s |-> u[1], ph |-> u[2], last |-> TRUE]>>
                                  ELSE <<[s |-> u[1], ph |-> u[2], last |-> TRUE]>>)
  /\ UNCHANGED <<pyVars, futVars, engVars, dropped, dropsLeft, taskVars, viol>>

Drop ==
  /\ dropsLeft > 0 /\ ~dropped
  /\ dropped' = TRUE /\ dropsLeft' = dropsLeft - 1
  /\ UNCHANGED <<pyVars, futVars, engVars, toSrv, net, taskVars, viol>>

\* protocol_.data_received(data): feed, then `_after(status)`
DataReceived ==
  /\ net # <<>> /\ (transport = "open" \/ (LateCallbacks /\ transport = "closed"))
  /\ LET frag == Head(net)
         used == pyH = "set" \/ ~GuardData        \* `if handle is not None`
         live == eng = "Ready" /\ pq # <<>> /\ Head(pq) = frag.s
     IN /\ net' = Tail(net)
        /\ IF ~used
           THEN UNCHANGED <<pyVars, futVars, engVars, toSrv, viol>>
           ELSE IF ~live \/ ~frag.last
           THEN /\ viol' = viol \cup Touch
                /\ UNCHANGED <<pyVars, futVars, engVars, toSrv>>
           ELSE IF phase = 1
           THEN /\ phase' = 2 /\ Emit(<<frag.s, 2>>)
                /\ viol' = viol \cup Touch
                /\ UNCHANGED <<pyVars, futVars, heap, freeCnt, freePend, eng, pq, holdId, defStmt, wk, wkStmt>>
           ELSE \* the statement completes: conn_step moves its envelope to `result`
                /\ pq' = Tail(pq)
                /\ phase' = 1
                /\ AfterResult(frag.s, Touch)
                /\ IF Tail(pq) # <<>> THEN Emit(<<Head(Tail(pq)), 1>>) ELSE UNCHANGED toSrv
                /\ UNCHANGED <<pyH, closed, inTxn, failedPy, transport, rend, futOwn, nextFut, nextStmt, st,
                               heap, freeCnt, freePend, eng, wk, wkStmt>>
  /\ UNCHANGED <<dropped, dropsLeft, taskVars>>

\* protocol_.connection_lost(exc): after a drop, or after our own transport.close()
ConnLost ==
  /\ transport \in {"open", "closed"} /\ (dropped \/ transport = "closed")
  /\ transport' = "none" /\ net' = <<>>
  /\ LET used == pyH = "set" \/ ~GuardData
     IN IF ~used
        THEN UNCHANGED <<pyH, closed, inTxn, failedPy, inflight, curFut, rend, futVars, engVars, toSrv, viol>>
        ELSE /\ failedPy' = TRUE
             /\ eng' = "Failed"                      \* Core::on_eof -> fail
             /\ IF pq # <<>>                          \* the pending statement completes with an error
                THEN /\ pq' = Tail(pq) /\ phase' = 1
                     /\ AfterResult(Head(pq), Touch)
                     /\ UNCHANGED <<futOwn, nextFut, nextStmt, st>>
                ELSE /\ viol' = viol \cup Touch
                     /\ UNCHANGED <<pq, phase, inflight, curFut, futVars, holdId, defStmt>>
             /\ UNCHANGED <<pyH, closed, inTxn, rend, heap, freeCnt, freePend, wk, wkStmt, toSrv>>
  /\ UNCHANGED <<dropped, dropsLeft, taskVars>>

\* the executor thread runs ffi_conn_finish(handle)
WorkerFinish ==
  /\ wk = "running"
  /\ wk' = "finished"
  /\ viol' = viol \cup Touch
  /\ holdId' = wkStmt
  /\ defStmt' = 0
  /\ UNCHANGED <<pyVars, futVars, heap, freeCnt, freePend, eng, pq, phase, wkStmt, netVars, taskVars>>

----------------------------------------------------------------------------
Next ==
  \/ \E t \in Tasks :
       \/ Acquire(t) \/ Release(t) \/ Rel(t) \/ StartStmt(t) \/ E1(t) \/ E1W(t) \/ E2W(t) \/ E2Y(t)
       \/ Resume(t) \/ E6W(t) \/ CancelAwait(t) \/ StartClose(t) \/ C3(t)
  \/ ServerStep \/ Drop \/ DataReceived \/ ConnLost \/ WorkerFinish \/ DeferredFree

\* The event loop eventually runs every callback it has; the network delivers;
\* the executor finishes. Cancellation, drop, new statements and close() are
\* the environment's choice and carry no fairness.
Fairness ==
  /\ WF_vars(ServerStep) /\ WF_vars(DataReceived) /\ WF_vars(ConnLost)
  /\ WF_vars(WorkerFinish) /\ WF_vars(DeferredFree)
  /\ \A t \in Tasks :
       /\ WF_vars(E1(t)) /\ WF_vars(E1W(t)) /\ WF_vars(E2W(t)) /\ WF_vars(E2Y(t))
       /\ WF_vars(Resume(t)) /\ WF_vars(E6W(t)) /\ WF_vars(C3(t))
       /\ WF_vars(Rel(t))

Spec == Init /\ [][Next]_vars /\ Fairness
SpecSafety == Init /\ [][Next]_vars

----------------------------------------------------------------------------
(*                              properties                                  *)

NoViolation == viol = {}

\* at most one statement in flight: the engine never sees a second submit
InvAtMostOneInFlight == "OverlapSubmit" \notin viol
\* a result reaches the future of the statement that produced it (or a drain
\* future that discards it), exactly once
InvDelivery == viol \cap {"StaleDelivery", "DoubleDelivery", "SetResultOnDoneFuture"} = {}
\* nothing touches the handle after free; freed exactly once
InvHandleLifetime == viol \cap {"UAF", "DoubleFree", "FreeWhileRender", "NullHandle"} = {}
InvFreedOnce == freeCnt <= 1 /\ (heap = "freed" => freeCnt = 1)
\* the engine's buffers (hold) stay valid for as long as someone reads them
InvViews == "DanglingView" \notin viol
\* the loop thread never rewrites what the render thread reads
InvNoRace == "RaceSubmit" \notin viol
\* a future some task awaits is never replaced behind its back
InvNoOrphan == "OrphanedFuture" \notin viol
\* after failure all later statements fail fast: the engine holds nothing
InvFailFast == eng = "Failed" => pq = <<>>
\* python's flag tracks the engine
InvInflightCoherent == (pq # <<>>) => inflight \/ pyH = "none" \/ ~Drain

\* no hang: every started statement completes (result/error) or is abandoned
Liveness == \A s \in 1..MaxStmt : (st[s] = "active") ~> (st[s] \in {"done", "cancelled"})

Symm == Permutations(Tasks)
=============================================================================
