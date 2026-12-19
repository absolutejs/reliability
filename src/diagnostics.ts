import {
  scanCalls,
  absent,
  unknown as unresolved,
  type ImportedCall,
} from "@absolutejs/doctor/source";
import type { DiagnosticsProvider, Finding } from "@absolutejs/doctor";
import { dirname, join } from "node:path";
import * as rules from "./rules";
const pkg = "@absolutejs/reliability";
const targets = new Map<string, string[]>([
  ["operationId", []],
  ["drainWebhookInbox", []],
  ["createPostgresTransactionRunner", []],
  ...["Memory", "Postgres"].flatMap((kind) => [
    [
      "create" + kind + "WebhookInboxStore",
      [
        "accept",
        "enqueue",
        "claimPending",
        "complete",
        "release",
        "markExecuting",
        "resolve",
        "quarantine",
        "listIndeterminate",
      ],
    ] as [string, string[]],
    ["create" + kind + "IdempotentOperationStore", ["begin", "renew"]] as [
      string,
      string[],
    ],
  ]),
]);
function same(file: string) {
  try {
    return (
      Bun.resolveSync(pkg + "/manifest.json", dirname(file)) ===
      join(import.meta.dir, "manifest.json")
    );
  } catch {
    return false;
  }
}
function inspect(call: ImportedCall): Pick<Finding, "status" | "detail"> {
  let partial = false;
  function read(value: unknown) {
    if (value === unresolved) {
      partial = true;
      return rules.dynamic;
    }
    return value === absent ? undefined : value;
  }
  const field = (key: string) => read(call.literal(key));
  const arg = (i: number, key?: string) => read(call.argumentLiteral!(i, key));
  const issues = new Set<string>();
  const add = (issue?: string) => {
    if (issue) issues.add(issue);
  };
  function count(v: unknown, key: string, required = false) {
    if (required || v !== undefined) add(rules.integer(v, key));
  }
  switch (call.method ?? call.name) {
    case "operationId":
      add(rules.scopeIssue(field));
      break;
    case "createPostgresTransactionRunner":
      add(rules.connectionIssue(read(call.callback!("connect"))));
      break;
    case "drainWebhookInbox": {
      const handler = read(call.callback!("handler"));
      if (handler !== true && handler !== rules.dynamic)
        add("Supply a webhook handler function.");
      if (call.literal("store") !== unresolved) add("Supply an inbox store.");
      count(field("limit"), "limit");
      count(field("leaseMs"), "leaseMs");
      break;
    }
    case "begin":
      add(rules.scopeIssue((k) => field("scope." + k)));
      add(rules.text(field("fingerprint"), "fingerprint"));
      count(field("leaseMs"), "leaseMs", true);
      break;
    case "renew":
      count(arg(2), "leaseMs", true);
      break;
    case "claimPending":
    case "listIndeterminate":
      count(field("limit"), "limit");
      if (call.method === "claimPending") count(field("leaseMs"), "leaseMs");
      break;
    default:
      if (!call.method) {
        if (call.name.includes("Memory"))
          return {
            status: "skip",
            detail:
              "Memory state is process-local. Use a durable shared store across workers.",
          };
        const transaction = read(call.callback!("transaction"));
        if (transaction !== true && transaction !== rules.dynamic)
          add("Supply a TransactionRunner with transaction().");
        break;
      }
      if (call.literal("$self") !== unresolved)
        add("Pass the full webhook identity instead of a bare event ID.");
      add(rules.identityIssue(field));
      if (call.method === "accept" || call.method === "enqueue") {
        add(rules.integer(field("occurredAt"), "occurredAt", 0));
        if (call.method === "accept") count(arg(1, "leaseMs"), "leaseMs");
        if (call.literal("payload") === absent)
          add("Include the webhook payload.");
      } else if (call.method === "resolve") {
        for (const key of ["actor", "reason", "reviewId"])
          add(rules.text(arg(1, key), key));
        const decision = arg(1, "decision");
        if (
          decision !== rules.dynamic &&
          decision !== "confirm" &&
          decision !== "replay"
        )
          add("Review and choose confirm or replay.");
      } else add(rules.text(arg(1), "fencing token"));
  }
  if (issues.size) return { status: "fail", detail: [...issues].join(" ") };
  return partial
    ? {
        status: "skip",
        detail: "Dynamic Reliability settings require runtime verification.",
      }
    : {
        status: "ok",
        detail:
          "Static Reliability settings checked. Database state and delivery outcomes remain unverified.",
      };
}
const provider: DiagnosticsProvider = {
  contract: 1,
  check(ctx) {
    const findings: Finding[] = [];
    const scan = scanCalls(
      ctx.root,
      (code) => code.includes(pkg),
      (call, { id, label, file }) => {
        const methods = targets.get(call.name);
        if (
          call.from !== pkg ||
          !methods ||
          (call.method && !methods.includes(call.method))
        )
          return;
        if (findings.length >= 96) return false;
        const result = same(call.importFile ?? file)
          ? inspect(call)
          : {
              status: "skip" as const,
              detail:
                "Different Reliability installation. Check from its own root.",
            };
        findings.push({
          id,
          label: label.slice(-76) + " " + (call.method ?? call.name),
          ...result,
        });
      },
      ctx.signal,
      { followImports: true, methods: new Set([...targets.values()].flat()) },
    );
    if (
      scan.truncated ||
      scan.skipped ||
      scan.configIssues ||
      scan.presetWarning ||
      findings.length >= 96
    )
      findings.push({
        id: "partial",
        label: "Reliability discovery",
        status: "warn",
        detail:
          "Scan may be incomplete. Check source size, syntax and import aliases.",
      });
    if (!findings.length && ctx.scope !== "quick")
      findings.push({
        id: "wiring",
        label: "Reliability wiring",
        status: "skip",
        detail: "No supported Reliability calls found.",
      });
    return findings;
  },
};
export default provider;
