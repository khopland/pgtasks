/** The tasks endpoint's answers, as the page reads them. */

export interface Config {
  endpoint: string | null;
  csrf: { header: string; token: string } | null;
}

export interface QueueCounts {
  scheduled: number;
  retrying: number;
  ready: number;
  active: number;
  suspended: number;
  deadLetters: number;
  due: number;
  failing: number;
  oldestFailingAt: string | null;
  oldestReadyAt: string | null;
  countedAt: string | null;
}

export interface ActionParameter {
  name: string;
  label: string;
  required: boolean;
  placeholder: string | null;
  options: string[];
  defaultValue: string | null;
}

export interface ViewAction {
  name: string;
  label: string;
  confirm: string | null;
  parameters?: ActionParameter[];
}

export interface TopicExtensionState {
  status: string | null;
  actions: ViewAction[];
}

export interface Setting {
  value: string;
  source: string;
}

export interface Topic {
  name: string;
  module: string | null;
  /** The extension that registered it, such as "feeds": its tasks are that extension's machinery. */
  owner: string | null;
  processing: boolean;
  pausedAt: string | null;
  extensions: Record<string, TopicExtensionState>;
  extensionErrors?: Record<string, string>;
  queue?: QueueCounts;
  settings?: Record<string, Setting>;
}

export interface HeldTopic {
  topic: string;
  gate: string;
  reason: string | null;
  since: string;
  until: string;
}

export interface FailingJob {
  name: string;
  failuresInARow: number;
  lastFailure: string | null;
  lastError: string | null;
}

export interface ThisNode {
  name: string;
  id: number;
  running: boolean;
  leader: boolean;
  leaseTermSeconds: number;
  processing: string[];
  held: HeldTopic[];
  failingJobs: FailingJob[];
}

export interface NodeRow {
  id: number;
  name: string;
  version: string | null;
  startedAt: string | null;
  heartbeatAt: string | null;
  leases: string[];
}

export type ColumnKind = "text" | "code" | "time" | "topic" | "flag" | "status" | "task" | "series";

export interface ViewColumn {
  key: string;
  label: string;
  kind: ColumnKind;
  /** Task data, hidden as payloads are. */
  payload?: boolean;
}

export type CellValue = string | number | boolean | null | CellValue[];

export interface ViewRow {
  key: string;
  values: Record<string, CellValue>;
  actions: string[];
}

export interface ExtensionView {
  name: string;
  title: string;
  note?: string | null;
  columns?: ViewColumn[];
  actions?: ViewAction[];
  rows?: ViewRow[];
  /** Whether its rows open on a page of their own. */
  detail?: boolean;
  error?: string;
}

/** A table on a row's page, such as a workflow run's journal. */
export interface DetailTable {
  name: string;
  title: string;
  note: string | null;
  columns: ViewColumn[];
  rows: ViewRow[];
}

/** One row of a view in full: GET /extensions/{view}/row?key=. */
export interface ViewDetail {
  name: string;
  key: string;
  title?: string;
  fields?: ViewColumn[];
  values?: Record<string, CellValue>;
  actions?: string[];
  tables?: DetailTable[];
  /** The view it is a row of: its title and actions. */
  view?: ExtensionView;
  error?: string;
}

export interface Overview {
  modules: Record<string, string[]>;
  topics: Topic[];
  node: ThisNode | null;
  nodes: NodeRow[];
  extensions: ExtensionView[];
  settings?: Record<string, Setting>;
  canMutate: boolean;
}

export type QueueState = "scheduled" | "retrying" | "ready" | "active" | "suspended" | "dead_letter";
export interface TaskProgress {
  /** From 0 to 1, or null if the handler gave only a message. */
  fraction: number | null;
  message: string | null;
  reportedAt: string;
}

export type Outcome = "succeeded" | "filtered" | "failed" | "redundant" | "cancelled" | "expired";

export interface StoredError {
  type?: string;
  message?: string;
  stack?: string | string[];
  stackTrace?: string | string[];
}

export interface Task {
  id: number;
  topic: string;
  identifier: string;
  state: QueueState | Outcome;
  finished: boolean;
  attempt: number;
  runAt: string | null;
  expiresAt: string | null;
  priority: number;
  node: number | null;
  reference: string | null;
  group: string | null;
  parentId: number | null;
  rootId: number | null;
  payloadType: string | null;
  payload: string | null;
  output: string | null;
  error: StoredError | string | null;
  previousOutcome: string | null;
  failures: number;
  firstFailedAt: string | null;
  createdAt: string | null;
  completedAt: string | null;
  /** How far the running task's handler says it has got; null unless it runs and reported. */
  progress?: TaskProgress | null;
  /** When an operator asked the running task to stop. */
  cancelRequestedAt?: string | null;
  headers: Record<string, string>;
}

export interface TaskPage {
  tasks: Task[];
  next: number | null;
}

export interface FinishedPage {
  tasks: Task[];
  order: "newest" | "oldest";
  next: string | null;
}

export interface DeadLetterPage {
  deadLetters: Task[];
  next: number | null;
}

export interface SearchPage {
  tasks: Task[];
  next: number | null;
}

export interface FlowPage {
  rootId: number;
  tasks: Task[];
  truncated: boolean;
}
