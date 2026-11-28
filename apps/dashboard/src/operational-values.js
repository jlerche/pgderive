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

export function trackIdleWal(previous, observation, generation) {
  const at = Date.parse(observation?.source_observed_at);
  const { slot_name: slot, end_lsn: position, retained_wal_bytes: bytes } = observation ?? {};
  if (!Number.isFinite(at) || !slot || !position || !/^\d+$/.test(bytes ?? "")) return null;
  const retained = BigInt(bytes);
  const sample = { at, slot, position, generation, retained, since: at, baseline: retained };
  if (!previous || previous.slot !== slot || previous.position !== position ||
      previous.generation !== generation) return sample;
  if (at < previous.at) return sample;
  if (at === previous.at) return previous;
  if (at - previous.at > 15_000 || retained < previous.retained) return sample;
  return { ...sample, since: previous.since, baseline: previous.baseline };
}

export function idleWalGrowth(trend) {
  if (!trend || trend.at - trend.since < 60_000) return null;
  const growth = trend.retained - trend.baseline;
  return growth >= 1_048_576n ? growth : null;
}
