import { resultValue } from "./result-values.js";

export function outputCount(value, elapsedMs = 0, failed = false) {
  const hasValue = value?.ready && typeof value.row_count === "string";
  const age = typeof value?.age_seconds === "number" ? Math.max(0, value.age_seconds) + Math.max(0, elapsedMs) / 1000 : null;
  const status = failed || value?.status === "unavailable" ? "unavailable" : !hasValue ? "pending" : value.status === "fresh" && age !== null && age < 90 ? "fresh" : "stale";
  return { status, age, text: hasValue ? resultValue(value.row_count, "int8") : "—",
    label: status === "fresh" ? "Measured" : status === "stale" ? "Stale · last known" : status === "unavailable" ? "Unavailable" + (hasValue ? " · last known" : "") : "Not measured yet" };
}
