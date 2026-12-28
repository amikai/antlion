export const title = "WaitFor* notification, generation reset, out-of-order Seq scan, and cancellation lifecycle";

export const colors = {
  Scanning: "blue",
  Parked: "orange",
  Waking: "teal",
  Rescanning: "purple",
  Done: "tan",
};

const seqLen = (seqObj) => (seqObj ? Object.keys(seqObj).length : 0);

const hasMatch = (records) => {
  if (!records) return false;
  return Object.values(records).some((r) => r && r.match === true);
};

export const state = (v) => {
  if (v.wPC === "done") {
    switch (v.wResult) {
      case "matched":
        return "Returned matching record";
      case "closed":
        return "Returned ErrClosed";
      case "serve_err":
        return "Returned serveErr";
      case "ctx_err":
        return "Returned ctx.Err";
      default:
        return "Returned";
    }
  }
  if (v.wPC === "select") {
    if (v.wChState === "orphaned") {
      return "Parked on orphaned notify channel";
    }
    if (v.wChState === "closed" && v.ctxCanceled) {
      return "Select ready on notify and ctx.Done";
    }
    if (v.wChState === "closed") {
      return "Select woken by broadcast";
    }
    if (v.ctxCanceled) {
      return "Select woken by ctx.Done";
    }
    if (v.resets > 0) {
      return "Parked after Reset";
    }
    return "Parked in select";
  }
  if (v.wPC === "eval_batch") {
    if (v.wBatchHasMatch) {
      return "Batch matched predicate";
    }
    if (v.wCtxErr || v.wClosed || v.wServeErr) {
      return "Checking terminal error outside mu";
    }
    return "Evaluating batch outside mu";
  }
  if (v.wCtxErr) {
    return "Final rescan after ctx.Done";
  }
  if (v.resets > 0) {
    return "Rescanning after Reset";
  }
  if (hasMatch(v.records)) {
    return "Ready to scan matching record";
  }
  if (seqLen(v.records) > 0) {
    return "Ready to scan recorded entries";
  }
  return "Waiter loop start";
};

export const group = (v) => {
  if (v.wPC === "done") {
    return "Done";
  }
  if (v.wPC === "select") {
    if (v.wChState === "closed" || v.ctxCanceled) {
      return "Waking";
    }
    return "Parked";
  }
  if (v.wCtxErr || v.resets > 0) {
    return "Rescanning";
  }
  return "Scanning";
};

export const step = (action, from, to) => {
  switch (action) {
    case "StepRecord":
    case "RecordEntry":
      if (to.outOfOrderInserted && !from.outOfOrderInserted) {
        return "server inserts earlier Seq out of order";
      }
      if (hasMatch(to.records) && !hasMatch(from.records)) {
        return "server records matching entry";
      }
      return "server records non-matching entry";
    case "ResetRecords":
      return "server resets records and increments gen";
    case "CloseServer":
      return "server closes and broadcasts";
    case "FailServe":
      return "serve loop fails and broadcasts";
    case "CancelCtx":
      return "caller cancels ctx";
    case "WaiterReadCtxBeforeLock":
      return "waiter reads ctx.Err before lock";
    case "WaiterScanUnderMu":
      if (to.wBatchHasMatch) {
        return "waiter scans matching batch under mu";
      }
      if (to.wGen !== from.wGen && from.wHaveGen) {
        return "waiter detects gen change and resets cursor";
      }
      return "waiter scans under mu and snapshots notify";
    case "WaiterEvalAndPark":
      if (to.wPC === "done") {
        return `waiter returns ${to.wResult}`;
      }
      return "waiter parks in select";
    case "WaiterWakeOnChan":
      return "select wakes on <-ch";
    case "WaiterWakeOnCtx":
      if (to.wPC === "done") {
        return "select returns ctx.Err without rescan";
      }
      return "select wakes on <-ctx.Done for final rescan";
    case "Done":
      return "quiescent";
    default:
      return action;
  }
};
