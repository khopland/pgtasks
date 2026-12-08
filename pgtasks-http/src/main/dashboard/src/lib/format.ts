import type { Outcome, QueueState, StoredError, Task } from "../api/types";

export const HIDDEN = "******";

export const OUTCOMES: Outcome[] = ["succeeded", "failed", "cancelled", "expired", "filtered", "redundant"];
export const STATES: QueueState[] = ["ready", "active", "scheduled", "retrying", "suspended", "dead_letter"];

/** Visual weight of a status: what colour its badge gets. */
export type Tone = "ok" | "warn" | "bad" | "info" | "neutral" | "accent";

/** The tone of a task's state, a run's status, or any short status an extension reports. */
export function stateTone(state: string): Tone {
  switch (state.toLowerCase().replace(/[ -]/g, "_")) {
    case "succeeded":
    case "completed":
    case "ok":
    case "healthy":
    case "closed":
      return "ok";
    case "failed":
    case "dead_letter":
    case "stuck":
    case "compensation_failed":
    case "open":
    case "error":
      return "bad";
    case "retrying":
    case "cancelled":
    case "expired":
    case "suspended":
    case "terminated":
    case "compensating":
    case "paused":
    case "half_open":
      return "warn";
    case "active":
    case "running":
      return "accent";
    case "ready":
    case "scheduled":
    case "pending":
    case "waiting":
      return "info";
    default:
      return "neutral";
  }
}

export function stateLabel(state: string): string {
  return state === "dead_letter" ? "dead letter" : state.replace(/_/g, " ");
}

/** The text with its first letter in upper case. */
export function sentence(text: string): string {
  return text.charAt(0).toUpperCase() + text.slice(1);
}

export function formatNumber(value: number | null | undefined): string {
  return typeof value === "number" ? value.toLocaleString() : "—";
}

/** A compact count: 1.2k, 3.4M. */
export function compact(value: number): string {
  if (Math.abs(value) < 10_000) {
    return value.toLocaleString();
  }
  return new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 }).format(value);
}

/** A length of time, roughly: 4 s, 12 min, 3.5 h, 2.1 d. */
export function duration(ms: number): string {
  const abs = Math.abs(ms);
  if (abs < 1000) {
    return `${Math.round(abs)} ms`;
  }
  const s = abs / 1000;
  if (s < 60) {
    return `${s < 10 ? s.toFixed(1).replace(/\.0$/, "") : Math.round(s)} s`;
  }
  const m = s / 60;
  if (m < 60) {
    return `${Math.round(m)} min`;
  }
  const h = m / 60;
  if (h < 48) {
    return `${h < 10 ? h.toFixed(1).replace(/\.0$/, "") : Math.round(h)} h`;
  }
  const d = h / 24;
  return `${d < 10 ? d.toFixed(1).replace(/\.0$/, "") : Math.round(d)} d`;
}

export function ageMs(iso: string | null | undefined, now = Date.now()): number | null {
  if (!iso) {
    return null;
  }
  const at = Date.parse(iso);
  return Number.isNaN(at) ? null : now - at;
}

/** "3 min ago", "in 2 h", "now". */
export function relative(iso: string, now = Date.now()): string {
  const ms = ageMs(iso, now);
  if (ms === null) {
    return "—";
  }
  if (Math.abs(ms) < 1500) {
    return "now";
  }
  return ms > 0 ? `${duration(ms)} ago` : `in ${duration(ms)}`;
}

export function absolute(iso: string): string {
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? iso : date.toLocaleString();
}

/** How long a finished task took from push to completion. */
export function took(task: Pick<Task, "createdAt" | "completedAt">): number | null {
  if (!task.createdAt || !task.completedAt) {
    return null;
  }
  return Date.parse(task.completedAt) - Date.parse(task.createdAt);
}

/** The endpoint gives an error as an object with a type, a message and a stack; older ones as JSON text. */
export function parseError(error: StoredError | string | null | undefined): StoredError | null {
  if (!error || error === HIDDEN) {
    return null;
  }
  if (typeof error === "object") {
    return error;
  }
  try {
    const parsed: unknown = JSON.parse(error);
    return parsed && typeof parsed === "object" ? (parsed as StoredError) : { message: String(parsed) };
  } catch {
    return { message: error };
  }
}

/** The short form of an exception type: java.lang.IllegalStateException → IllegalStateException. */
export function shortType(type: string | undefined): string {
  if (!type) {
    return "";
  }
  const dot = type.lastIndexOf(".");
  return dot < 0 ? type : type.slice(dot + 1);
}

/**
 * The gist of a long text for one line: up to its first line break or stack frame, with the
 * packages of exception classes left out.
 */
export function gist(text: string): string {
  const frame = text.search(/\n|\s+at\s+[\w$.]+\(/);
  const head = (frame < 0 ? text : text.slice(0, frame)).trim();
  return head.replace(/\b(?:[a-z_$][\w$]*\.)+([A-Z][\w$]*(?:Exception|Error|Throwable))\b/g, "$1");
}

/** Whether a value is too long to show whole in a table cell. */
export function isLong(text: string): boolean {
  return text.length > 120 || text.includes("\n");
}

/** Pretty-printed JSON when the text is JSON, else null. */
export function prettyJson(text: string): string | null {
  const trimmed = text.trim();
  if (!(trimmed.startsWith("{") || trimmed.startsWith("["))) {
    return null;
  }
  try {
    return JSON.stringify(JSON.parse(trimmed), null, 2);
  } catch {
    return null;
  }
}

export function isJson(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/** A datetime-local input's value for a time, in the viewer's zone. */
export function localInput(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

/** An ISO time from a datetime-local input's value, or null if empty or not a time. */
export function fromLocalInput(value: string): string | null {
  if (!value) {
    return null;
  }
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

export function plural(count: number, one: string, many = one + "s"): string {
  return `${count.toLocaleString()} ${count === 1 ? one : many}`;
}

/**
 * Unfinished tasks whose last run failed and that will run again: the snapshot's failing count
 * includes dead letters, which have their own count.
 */
export function failingNotDead(queue: { failing: number; deadLetters: number } | undefined | null): number {
  return queue ? Math.max(0, queue.failing - queue.deadLetters) : 0;
}

/** The outcome rollup's text, such as "40 succeeded, 2 failed attempts", in parts with a tone each. */
export function todayParts(text: string): { text: string; tone: Tone }[] {
  return text.split(/,\s*/).filter(Boolean).map(part => ({
    text: part,
    tone: /succeeded/.test(part) ? "ok" : /dead|failed/.test(part) ? "bad" : /cancel|expired|delayed/.test(part) ? "warn" : "neutral",
  }));
}
