export function observationHealth(query, now, requestedAt, requestError) {
  const observation = query.operational;
  const age = query.observation_age_seconds == null || requestedAt == null ? null
    : Math.max(0, query.observation_age_seconds + (now - requestedAt) / 1000);
  const stale = age == null || age > 10 || Boolean(requestError);
  const healthy = !stale && query.state === "running" && observation?.ready_at_observation === true;
  const label = !observation ? "Awaiting engine observation" : stale ? "Observation stale"
    : healthy ? "Engine healthy" : "Engine not ready";
  return { age, stale, healthy, label };
}

export function relativeTime(timestampMs, wallNow) {
  const seconds = Math.max(0, Math.floor((wallNow - timestampMs) / 1000));
  const relative = seconds < 60 ? seconds + "s" : seconds < 3600 ? Math.floor(seconds / 60) + "m"
    : seconds < 86400 ? Math.floor(seconds / 3600) + "h" : Math.floor(seconds / 86400) + "d";
  return relative + " ago";
}

export function publicationLag(observation) {
  const committed = Date.parse(observation?.source_commit_at);
  const sampled = Date.parse(observation?.publication_sample_at);
  const elapsed = sampled - committed;
  return Number.isFinite(elapsed) && elapsed >= 0 ? elapsed : null;
}
