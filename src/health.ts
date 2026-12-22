/**
 * `@absolutejs/reliability/health` — the health checks of the webhook inbox, delivery outbox and idempotent operations, for
 * `@absolutejs/health`. Each check is described, so a status page can import
 * it. All of them are for the team.
 *
 *   const checker = createHealthChecker({
 *     checks: createReliabilityHealthChecks(),
 *   });
 *
 * Nothing to wire: the stores and `drainWebhookInbox` record as they run.
 * Pass your inboxes as `inboxes` to also report events waiting for review.
 * A stale lease, an unknown event, a conflicting payload or a review that
 * already moved on are the store's answers, never failures.
 */
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import {
  reliabilityCounts,
  reliabilityHealthEvents,
  type ReliabilityFailureKind,
  type ReliabilityHealthEvent,
  type ReliabilityHealthSeries,
} from "./healthLog";
import type { WebhookInboxStore } from "./inbox";

export {
  clearReliabilityHealthLog,
  type ReliabilityHealthEvent,
} from "./healthLog";

export type ReliabilityHealthCheckName =
  | "reliability_store"
  | "reliability_handlers"
  | "reliability_backlog"
  | "reliability_operations"
  | "reliability_review";

export type ReliabilityHealthOptions = {
  /** Suggested status page heading, for checks you make public. */
  group?: string;
  /** The window failures are counted over. Default 15 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check. Default 3. */
  failAfter?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly ReliabilityHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<
    Record<ReliabilityHealthCheckName, Partial<HealthDescription>>
  >;
  /** Clock, for tests. */
  now?: () => number;
  /** Inboxes or outboxes to ask for events waiting for a person's review
   *  (`reliability_review`), by a name for the status page. Asked on every
   *  check; the check is left out when none are given. */
  inboxes?: Readonly<
    Record<string, Pick<WebhookInboxStore<unknown>, "listIndeterminate">>
  >;
};

const SOURCE = "@absolutejs/reliability";
/* Enough to say "many" without reading a whole backlog on every check. */
const REVIEW_LIMIT = 100;
const MINUTE = 60_000;
const DEFAULT_WINDOW_MS = 15 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_FAIL_AFTER = 3;
/* Half of them failing is broken, even when others get through. */
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;

/* Refused credentials or missing tables stop everything until fixed. */
const LASTING: readonly ReliabilityHealthEvent["kind"][] = [
  "credentials",
  "schema",
];
const REASONS: Partial<Record<ReliabilityFailureKind, string>> = {
  indeterminate: ": a worker stopped mid-way, so the outcome is unknown",
  invalid: ": it returns values it can't use",
  late: ": events waited more than 10 min to be handled",
  busy: ": it is rate limiting or out of capacity",
  conflict: ": writes keep colliding",
  credentials: ": it refuses the app's credentials",
  down: ": it can't be reached",
  full: ": it is out of space",
  permission: ": it refuses the app's role",
  readonly: ": it only accepts reads",
  rejected: ": it refuses the request",
  schema: ": its tables are missing or out of date",
  timeout: ": it doesn't answer in time",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly ReliabilityHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, one: string, many: string) =>
  `${count} ${count === 1 ? one : many}`;
const times = (count: number) => plural(count, "time", "times");

const reason = (events: readonly ReliabilityHealthEvent[]) => {
  const [first] = events;
  return first &&
    first.kind !== "success" &&
    events.every((event) => event.kind === first.kind)
    ? (REASONS[first.kind] ?? "")
    : "";
};

export const createReliabilityHealthChecks = (
  options: ReliabilityHealthOptions = {},
): HealthCheckDefinition[] => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const excluded = new Set(options.exclude ?? []);
  const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: ReliabilityHealthCheckName,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    const audience =
      options.describe?.[name]?.audience ?? description.audience ?? "team";
    checks.push({
      check: async () => graced(await check()),
      describe: {
        impact: "degraded",
        ...(options.group && audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        audience,
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each part is judged by itself, so one that always fails can't hide behind
   * the others. */
  const judge = (
    series: ReliabilityHealthSeries,
    words: { failed: string; working: string },
    settings: { quiet?: ReliabilityFailureKind; share?: number } = {},
  ) => {
    const since = now() - windowMs;
    const tolerated = settings.share ?? 0;
    const events = reliabilityHealthEvents(series).filter(
      (event) => event.at >= since,
    );
    const byPart = Map.groupBy(events, (event) => event.key);
    const parts = [...byPart].map(([key, own]) => {
      const counts = reliabilityCounts(series, key, since);
      return {
        counts,
        failures: own.filter((event) => !event.ok),
        key,
        row: failuresInRow(own),
        share: counts.failed / Math.max(1, counts.failed + counts.ok),
      };
    });
    const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
    const observed = {
      failing: parts
        .filter((part) => part.failures.length > 0)
        .map((part) => part.key),
      failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
      failuresInRow: worst[0]?.row.length ?? 0,
      successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
      windowMs,
    };
    const stays = worst.find(({ row }) => {
      const last = row.at(-1);
      return last !== undefined && LASTING.includes(last.kind);
    });
    if (stays)
      return verdict(
        "fail",
        `${words.failed}${reason(stays.row.slice(-1))}`,
        observed,
      );
    const [longest] = worst;
    if (longest && longest.row.length >= failAfter)
      return verdict(
        "fail",
        `${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`,
        observed,
      );
    const message = (part: (typeof parts)[number]) =>
      `${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`;
    const broken = parts.find(
      ({ counts, share }) =>
        counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE && share >= BROKEN_SHARE,
    );
    if (broken) return verdict("fail", message(broken), observed);
    // A quiet kind only counts in a row or as a broken share: anyone can
    // send one forged request.
    const some = parts.find(
      ({ failures, share }) =>
        failures.some((event) => event.kind !== settings.quiet) &&
        share >= tolerated,
    );
    if (some) return verdict("warn", message(some), observed);
    return verdict("pass", words.working, observed);
  };

  const part = (
    name: ReliabilityHealthCheckName,
    series: ReliabilityHealthSeries,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    words: { failed: string; working: string },
    settings?: { quiet?: ReliabilityFailureKind },
  ) =>
    add(name, { impact: "partial_outage", ...description }, () =>
      judge(series, words, settings),
    );

  part(
    "reliability_store",
    "store",
    {
      summary:
        "Saving and claiming webhook events, outgoing deliveries and idempotent operations. When it fails, provider events are refused or wait, and operations can't be claimed.",
      title: "Webhook inbox and operation store",
    },
    {
      failed: "Reliability storage failed",
      working: "Reliability storage is working",
    },
  );
  part(
    "reliability_handlers",
    "handlers",
    {
      impact: "degraded",
      summary:
        "The app's handler for each provider's webhook events. A failed event is set aside for review, so what it reported (a delivery, a payment, an opt-out) isn't applied.",
      title: "Webhook event handling",
    },
    {
      failed: "Webhook events failed to be handled",
      working: "Webhook events are handled",
    },
  );
  part(
    "reliability_backlog",
    "lag",
    {
      impact: "degraded",
      summary:
        "How long received webhook events wait before they are handled. Late events mean the draining worker is stopped or behind.",
      title: "Webhook event backlog",
    },
    {
      failed: "Webhook events were handled late",
      working: "Webhook events are handled promptly",
    },
  );
  part(
    "reliability_operations",
    "operations",
    {
      impact: "degraded",
      summary:
        "Idempotent operations whose worker stopped mid-way, so nobody knows if they ran. Each needs reconciling before it is retried.",
      title: "Interrupted operations",
    },
    {
      failed: "Operations were left with an unknown outcome",
      working: "Operations finish with a known outcome",
    },
  );

  const inboxes = Object.entries(options.inboxes ?? {});
  /* Asked of the store itself, not the in-process log: an event set aside by
   * another instance, or before a restart, still waits for someone. */
  if (inboxes.length > 0)
    add(
      "reliability_review",
      {
        summary:
          "Webhook events and deliveries set aside because their handler failed or stopped mid-way. Until someone confirms or replays each one, what it reported isn't applied.",
        title: "Events waiting for review",
      },
      async () => {
        const waiting: Record<string, number> = {};
        const unreadable: string[] = [];
        await Promise.all(
          inboxes.map(async ([label, inbox]) => {
            try {
              const pending = await inbox.listIndeterminate({
                limit: REVIEW_LIMIT,
                now: now(),
              });
              if (pending.length > 0) waiting[label] = pending.length;
            } catch {
              unreadable.push(label);
            }
          }),
        );
        const observed = { unreadable, waiting };
        const total = Object.values(waiting).reduce((sum, n) => sum + n, 0);
        if (total > 0) {
          const count =
            total >= REVIEW_LIMIT * Object.keys(waiting).length
              ? `${total}+`
              : `${total}`;
          return verdict(
            "fail",
            `${count} ${total === 1 ? "event waits" : "events wait"} for review in ${Object.keys(waiting).toSorted().join(", ")}`,
            observed,
          );
        }
        if (unreadable.length > 0)
          return verdict(
            "warn",
            `Can't read the review queue of ${unreadable.toSorted().join(", ")}`,
            observed,
          );
        return verdict("pass", "No events wait for review", observed);
      },
    );

  return checks;
};
