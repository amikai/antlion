export const title = "Wiretest multi-dial pending queue FIFO, blocked-dial timeout accounting, and listener teardown";

export const colors = {
  Idle: "blue",
  Queued: "teal",
  Blocked: "orange",
  Closing: "purple",
  Done: "tan",
};

const seqLen = (seqObj) => (seqObj ? Object.keys(seqObj).length : 0);
const setLen = (arr) => (Array.isArray(arr) ? arr.length : 0);
const vals = (rec) => (rec ? Object.values(rec) : []);

export const state = (v) => {
  const pcs = vals(v.dialPC);
  const allDone = pcs.length > 0 && pcs.every((p) => p === "accepted" || p === "done");
  if (allDone) {
    if (v.netPart > 0 || v.netHeld > 0) {
      return "All dials finished with blocked timeout stats";
    }
    return "All dials accepted or finished";
  }
  if (!v.lnOpen) {
    if (setLen(v.refusedDials) > 0) {
      return "Listener closed with blocked dials in refusedDials";
    }
    if (setLen(v.blockedDials) > 0) {
      return "Listener closed with dials in blockedDials";
    }
    return "Listener closed, draining dial failures";
  }
  if (seqLen(v.lnPending) >= 2) {
    return "Two dials queued in listener pending FIFO";
  }
  if (seqLen(v.lnPending) === 1 && setLen(v.blockedDials) >= 1) {
    return "One dial queued and one dial blocked";
  }
  if (seqLen(v.lnPending) === 1) {
    return "One dial queued in listener pending";
  }
  if (setLen(v.blockedDials) > 0) {
    return "Dial waiting in blockedDials";
  }
  if (pcs.some((p) => p === "failing")) {
    return "Recording dial timeout or failure";
  }
  return "Listener open, dials idle";
};

export const group = (v) => {
  const s = state(v);
  if (s === "Listener open, dials idle") {
    return "Idle";
  }
  if (
    s === "One dial queued in listener pending" ||
    s === "Two dials queued in listener pending FIFO"
  ) {
    return "Queued";
  }
  if (
    s === "Dial waiting in blockedDials" ||
    s === "One dial queued and one dial blocked"
  ) {
    return "Blocked";
  }
  if (
    s === "Listener closed with blocked dials in refusedDials" ||
    s === "Listener closed with dials in blockedDials" ||
    s === "Listener closed, draining dial failures" ||
    s === "Recording dial timeout or failure"
  ) {
    return "Closing";
  }
  return "Done";
};

export const step = (action, from, to) => {
  switch (action) {
    case "StepDialStart":
      return setLen(to.blockedDials) > setLen(from.blockedDials)
        ? "dial enters blockedDials on blocked path"
        : "dial appends to listener pending queue";
    case "AcceptClaim":
      return "Accept claims earliest live unblocked dial";
    case "StepSetPartition":
      return "switch toggles partition on client link";
    case "StepIsolate":
      return "switch isolates client endpoint";
    case "StepRejoin":
      return "switch rejoins client endpoint";
    case "StepHold":
      return "switch holds client link";
    case "StepRelease":
      return "switch releases hold on client link";
    case "StepHeal":
      return "switch heals partition/isolation on client";
    case "NetRefuse":
      return "switch refuses new and unblocked dials";
    case "NetAllow":
      return "switch allows dials again";
    case "StepDialBlockedResume":
      return "unblocked dial leaves blockedDials";
    case "StepDialTimeout":
      return "dial context deadline expires";
    case "StepDialCancel":
      return "dial context cancels";
    case "StepDialBlockedExit":
      return "ended dial leaves blockedDials";
    case "StepDialQueuedExit":
      return "ended dial leaves pending or refusedDials";
    case "StepDialFinishFailure":
      return to.netPart > from.netPart
        ? "dialFailure records Partitioned timeout"
        : to.netHeld > from.netHeld
          ? "dialFailure records Held timeout"
          : "dialFailure returns refusal or cancel";
    case "ListenerClose":
      return "listener closes and unregisters";
    case "NetCloseBegin":
      return "Net.Close closes all dials and listeners";
    case "Done":
      return "quiescent";
    default:
      return action;
  }
};
