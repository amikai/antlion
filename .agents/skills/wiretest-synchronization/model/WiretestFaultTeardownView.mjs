export const title = "Wiretest FaultConn teardown serialization and unsupported Reset lifecycle";

export const colors = {
  Open: "blue",
  InFlight: "orange",
  Waiting: "purple",
  Closed: "teal",
  Done: "tan",
};

const callersOf = (rec) => (rec ? Object.values(rec) : []);

export const state = (v) => {
  const pcs = callersOf(v.tdPC);
  const allDone = pcs.length > 0 && pcs.every((p) => p === "done");
  if (allDone) {
    return v.closedUnderlying
      ? "All callers done, underlying closed"
      : "All callers done, underlying still open";
  }
  if (v.closeInFlight) {
    if (pcs.some((p) => p === "wait")) {
      return "Teardown in flight with waiting caller";
    }
    return "Teardown in flight on underlying conn";
  }
  if (v.closedUnderlying) {
    return "Underlying closed, cached result ready";
  }
  if (pcs.some((p) => p === "wait")) {
    return "Waiter woken after in-flight teardown cleared";
  }
  if (v.gateClosed) {
    return "Gate closed, entering teardown";
  }
  if (pcs.some((p) => p !== "idle")) {
    return "Reset probing underlying support";
  }
  return "FaultConn open and idle";
};

export const group = (v) => {
  const s = state(v);
  if (s === "FaultConn open and idle" || s === "Reset probing underlying support") {
    return "Open";
  }
  if (s === "Teardown in flight on underlying conn") {
    return "InFlight";
  }
  if (
    s === "Teardown in flight with waiting caller" ||
    s === "Waiter woken after in-flight teardown cleared" ||
    s === "Gate closed, entering teardown"
  ) {
    return "Waiting";
  }
  if (s === "Underlying closed, cached result ready") {
    return "Closed";
  }
  return "Done";
};

export const step = (action, from, to) => {
  switch (action) {
    case "StepStartClose":
      return "caller starts Close and closes gate";
    case "StepStartDisconnect":
      return "DisconnectAfterBytes triggers teardown";
    case "StepStartReset":
      return "caller starts Reset";
    case "StepTeardownInspect":
      if (to.closeInFlight && !from.closeInFlight) {
        return "caller claims closeInFlight";
      }
      if (callersOf(to.tdPC).includes("wait") && !callersOf(from.tdPC).includes("wait")) {
        return "concurrent caller waits on closeInFlight";
      }
      if (to.closedUnderlying) {
        return "caller returns cached teardown result";
      }
      return "unsupported Reset returns early";
    case "StepTeardownWakeFromWait":
      return "waiter wakes and retries teardown";
    case "StepTeardownRunUnderlying":
      if (to.underlyingResetAcceptedCount > from.underlyingResetAcceptedCount) {
        return "underlying Reset succeeds";
      }
      if (to.underlyingCloseCount > from.underlyingCloseCount) {
        return "underlying Close runs";
      }
      return "underlying Reset returns ErrUnsupported";
    case "StepTeardownFinishDefer":
      return to.closedUnderlying
        ? "defer caches result and closes inFlight"
        : "defer clears inFlight leaving conn open";
    case "StepResetPostGate":
      return to.gateClosed && !from.gateClosed
        ? "Reset closes FaultConn gate"
        : "unsupported Reset leaves gate open";
    case "Done":
      return "quiescent";
    default:
      return action;
  }
};
