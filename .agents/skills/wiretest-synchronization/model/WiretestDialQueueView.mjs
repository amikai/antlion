export const title = "Wiretest D14 bounded TCP backlog, D15 host crash/pause, blocked-dial timeouts, and listener teardown";

export const colors = {
  Idle: "blue",
  Handshake: "cyan",
  Backlog: "teal",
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
    if (setLen(v.blockedDials) > 0) {
      return "Listener closed with dials in blockedDials";
    }
    return "Listener closed, draining dial failures";
  }
  if (v.lnHandshaking > 0) {
    return "Dial running unlocked OnHandshake";
  }
  if (seqLen(v.lnPending) >= 2) {
    return "Two established dials in listener backlog FIFO";
  }
  if (seqLen(v.lnPending) === 1 && setLen(v.blockedDials) >= 1) {
    return "One established dial in backlog and one dial blocked";
  }
  if (seqLen(v.lnPending) === 1) {
    return "One established dial in listener backlog";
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
  if (s === "Dial running unlocked OnHandshake") {
    return "Handshake";
  }
  if (
    s === "One established dial in listener backlog" ||
    s === "Two established dials in listener backlog FIFO"
  ) {
    return "Backlog";
  }
  if (
    s === "Dial waiting in blockedDials" ||
    s === "One established dial in backlog and one dial blocked"
  ) {
    return "Blocked";
  }
  if (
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
        : "dial reserves backlog slot and enters OnHandshake";
    case "StepHandshakeHookComplete":
      return seqLen(to.lnPending) > seqLen(from.lnPending)
        ? "OnHandshake finishes and queues established conn onto ln.pending"
        : "post-handshake check aborts dial";
    case "AcceptClaim":
      return "Accept pops Head(ln.pending) in strict FIFO order";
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
    case "StepHostPause":
      return "Host.Pause freezes host NIC";
    case "StepHostResume":
      return "Host.Resume unfreezes host NIC";
    case "HostCrashCli":
      return "Host.Crash(cli) clears paused, bumps crashGen, aborts blocked dials";
    case "HostCrashSrv":
      return "Host.Crash(srv) closes listener, resets backlog, refuses open dials";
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
    case "StepDialFinishFailure":
      return to.netPart > from.netPart
        ? "recordTCPBlockedTimeoutLocked records Partitioned timeout"
        : to.netHeld > from.netHeld
          ? "recordTCPBlockedTimeoutLocked records Held timeout"
          : "dialFailure returns refusal, reset, or cancel";
    case "ListenerClose":
      return "StreamListener.Close refuses SYN_PENDING and resets backlog";
    case "NetCloseBegin":
      return "Net.Close closes all dials and listeners";
    case "Done":
      return "quiescent";
    default:
      return action;
  }
};
