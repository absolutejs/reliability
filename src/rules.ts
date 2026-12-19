export const dynamic = Symbol("unresolved");
export function text(value: unknown, field: string) {
  if (
    value !== dynamic &&
    (typeof value !== "string" || !value.trim() || value.includes("\0"))
  )
    return "Provide a nonempty " + field + ".";
}
export function integer(value: unknown, field: string, min = 1) {
  if (
    value !== dynamic &&
    !(typeof value === "number" && Number.isSafeInteger(value) && value >= min)
  )
    return "Use a safe whole " + field + " of at least " + min + ".";
}
export function check(...issues: (string | undefined)[]) {
  const issue = issues.find(Boolean);
  if (issue) throw new TypeError(issue);
}
export function expiry(now: number, ms: number) {
  check(
    integer(now, "timestamp", 0),
    integer(ms, "leaseMs"),
    integer(now + ms, "lease deadline"),
  );
  return now + ms;
}
export function scopeIssue(get: (key: string) => unknown) {
  for (const key of ["namespace", "key", "provider", "account", "tenant"]) {
    const value = get(key);
    if (value === undefined && key !== "namespace" && key !== "key") continue;
    const issue = text(value, "scope." + key);
    if (issue) return issue;
  }
}
export function identityIssue(get: (key: string) => unknown) {
  for (const key of ["provider", "streamId", "eventId"]) {
    const issue = text(get(key), key);
    if (issue) return issue;
  }
}
export function active(until: number, now: number) {
  check(integer(now, "timestamp", 0));
  if (!Number.isSafeInteger(until) || until <= now)
    throw Error("lease expired");
}
export function connectionIssue(callable: unknown) {
  if (callable !== true && callable !== dynamic)
    return "Pass a pool with connect() so the transaction owns one client.";
}
