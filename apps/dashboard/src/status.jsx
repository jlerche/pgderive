import React from "react";

const states = {
  restarting: { label: "Restarting", tone: "progress", busy: true },
  rebuilding: { label: "Rebuilding", tone: "progress", busy: true },
  deleting: { label: "Deleting", tone: "progress", busy: true },
  paused: { label: "Paused", tone: "neutral" },
  pausing: { label: "Pausing", tone: "progress", busy: true },
  running: { label: "Running", tone: "success" },
  ready: { label: "Ready", tone: "success" },
  provisioning: { label: "Provisioning", tone: "progress", busy: true },
  checking: { label: "Checking", tone: "progress", busy: true },
  stale: { label: "Check stale", tone: "warning" },
  recovering: { label: "Recovering", tone: "warning" },
  failed: { label: "Failed", tone: "danger" },
  unreachable: { label: "Unreachable", tone: "danger" },
};

export const queryStatuses = ["running", "provisioning", "restarting", "rebuilding", "pausing", "paused", "recovering", "deleting", "failed"].map((value) => ({ value, label: states[value].label }));

export function StatusBadge({ state }) {
  const status = states[state] || { label: "Unknown status", tone: "neutral" };
  return <span className={`status status-${status.tone}`}>
    <span aria-hidden="true" className={status.busy ? "status-dot status-spinner" : "status-dot"} />
    {status.label}
  </span>;
}
