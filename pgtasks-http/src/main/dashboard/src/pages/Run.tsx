import { useState, type ReactNode } from "react";
import { href, topicHref } from "../app/router";
import { runHref } from "../app/views";
import { useViewRow } from "../api/queries";
import type { CellValue, ViewDetail, ViewRow } from "../api/types";
import { CodeBlock } from "../components/Code";
import { DetailActions, DetailTableCard } from "../components/Detail";
import { Icon, type IconName } from "../components/Icon";
import { Due, When } from "../components/Time";
import { Card, CopyButton, cx, Empty, Kv, Loading, Notice, PageHeader, StateBadge, Value } from "../components/ui";
import { absolute, duration, gist, HIDDEN, isLong, plural, sentence, stateLabel, stateTone, type Tone } from "../lib/format";

const FINISHED = new Set(["completed", "failed", "cancelled", "terminated"]);
/** Runs that stopped and wait for an operator to retry them. */
const NEEDS_OPERATOR = new Set(["stuck", "compensation_failed"]);
/** How many of a long journal's newest events show before the rest are asked for. */
const SHOWN = 60;

function text(value: CellValue | undefined): string | null {
  return value === null || value === undefined || value === "" ? null : String(value);
}

function number(value: CellValue | undefined): number | null {
  return typeof value === "number" ? value : null;
}

/**
 * A workflow run, by its id or as {@code <workflow>/<key>}: where it is, what its code did call by
 * call, the tasks that drove it, and what an operator can do with it.
 */
export function RunPage({ runKey }: { runKey: string }) {
  const row = useViewRow("flow-runs", runKey);
  const crumbs = [{ label: "Workflows", href: href("workflows") }];
  if (row.error && !row.data) {
    const gone = "status" in row.error && row.error.status === 404;
    const bad = "status" in row.error && row.error.status === 400;
    return (
      <>
        <PageHeader crumbs={crumbs} title={<span className="mono">{runKey}</span>} />
        <Notice tone={gone || bad ? "info" : "bad"}>
          {gone ? "No such run. Finished runs are deleted after flow.retention." : bad ? <>Name a run by its id, or as <code className="mono">workflow/key</code>.</> : row.error.message}
        </Notice>
      </>
    );
  }
  if (!row.data) {
    return <Loading />;
  }
  if (row.data.error) {
    return (
      <>
        <PageHeader crumbs={crumbs} title={<span className="mono">{runKey}</span>} />
        <Notice tone="warn">The run could not be read: <code className="mono">{row.data.error}</code></Notice>
      </>
    );
  }
  return <Run detail={row.data} />;
}

function Run({ detail }: { detail: ViewDetail }) {
  const values = detail.values ?? {};
  const status = text(values.status) ?? "unknown";
  const workflow = text(values.workflow) ?? "?";
  const topic = text(values.topic);
  const key = text(values.key) ?? detail.key;
  const id = text(values.run) ?? detail.key;
  const finished = FINISHED.has(status);
  const tables = new Map((detail.tables ?? []).map(table => [table.name, table]));
  const journal = tables.get("journal");
  const tasks = tables.get("tasks");
  const hidden = [values.input, values.output, values.error].includes(HIDDEN);
  const created = text(values.created);
  const ended = text(values.finished);
  const took = created && ended ? Date.parse(ended) - Date.parse(created) : null;
  const parent = text(values.parent);
  return (
    <>
      <PageHeader
        crumbs={[{ label: "Workflows", href: href("workflows") }, { label: workflow, href: href("workflows") }]}
        title={<span className="mono">{key}</span>}
        badges={<StateBadge state={status} />}
        actions={<DetailActions detail={detail} what={`${workflow}/${key}`} first={["retry", "signal"]} danger={["cancel", "terminate"]} icons={{ retry: "refresh", signal: "mail" }} />}
        subtitle={<>Run <span className="mono">#{id}</span> of <strong>{workflow}</strong>{values.version !== undefined ? <> v{String(values.version)}</> : null}{created ? <>, started <When at={created} /></> : null}</>}
      />
      {hidden ? <Notice tone="info" icon="lock">Inputs, outputs, results and error messages are hidden by <code className="mono">management.endpoint.tasks.show-values</code>.</Notice> : null}
      {NEEDS_OPERATOR.has(status) ? (
        <Notice tone="bad" icon="alert">
          {status === "stuck" ? "This run stopped: its code threw where it can't be retried, or it is no longer deterministic. Fix the code, then retry it." : "A compensation kept failing. Fix it and retry, or skip the compensations left."}
        </Notice>
      ) : null}
      <RunLifecycle values={values} status={status} />
      <div className="task-grid">
        <div className="task-main">
          <RunError error={values.error} status={status} />
          <Card title="Journal" icon="history" meta={journal ? <span className="muted">{plural(journal.rows.length, "event")}</span> : null} footer={journal?.note ? <span className="muted small">{journal.note}</span> : null}>
            {journal ? <Timeline events={journal.rows} status={status} values={values} /> : <Empty title="No journal." />}
          </Card>
          <div className="io-grid">
            <Payload title="Input" value={values.input} none="No input." />
            <Payload title="Output" value={values.output} none={finished ? "No output." : "Not finished yet."} />
          </div>
        </div>
        <div className="task-side">
          <Card title="Details">
            <Kv items={[
              ["Status", <StateBadge state={status} />],
              ["Workflow", <>{topic ? <a href={topicHref(topic)}>{workflow}</a> : workflow}{values.version !== undefined ? <span className="muted"> v{String(values.version)}</span> : null}</>],
              ["Key", <span className="copy-line"><code className="mono">{key}</code><CopyButton text={key} label="Copy the key" /></span>],
              ["Run", <span className="copy-line"><code className="mono">#{id}</code><CopyButton text={id} label="Copy the run id" /></span>],
              ...rows([
                ["Waiting for", text(values.waiting)],
                ["Wakes", text(values.wake) ? <Due at={text(values.wake)} /> : null],
                ["Deadline", text(values.deadline) ? <When at={text(values.deadline)} /> : null],
                ["Asked to stop", text(values.cancel)],
                ["Parent run", parent ? <a href={runHref(parent)} className="mono">#{parent}</a> : null],
              ]),
              ["Activations", number(values.activation)?.toLocaleString() ?? "—"],
              ...rows([["Continued as new", number(values.generation) ? plural(number(values.generation) ?? 0, "time") : null]]),
              ["Started", <When at={created} />],
              ["Updated", <When at={text(values.updated)} />],
              ...rows([
                ["Finished", ended ? <When at={ended} /> : null],
                ["Took", took !== null ? duration(took) : null],
              ]),
            ]} />
          </Card>
          {tasks ? <DetailTableCard table={tasks} icon="topics" empty="No task with the run's key is left in its topic." /> : null}
        </div>
      </div>
    </>
  );
}

/** Label and value pairs whose value is there. */
function rows(items: [string, ReactNode][]): [string, ReactNode][] {
  return items.filter(([, value]) => value !== null && value !== undefined && value !== "");
}

/** Started, where it is now or how it ended, and its deadline: the run's life in one line. */
function RunLifecycle({ values, status }: { values: Record<string, CellValue>; status: string }) {
  const steps: { label: ReactNode; at: string | null; tone: Tone; done: boolean; due?: boolean }[] = [
    { label: "Started", at: text(values.created), tone: "info", done: true },
  ];
  const activations = number(values.activation);
  if (activations && activations > 1) {
    steps.push({ label: `${plural(activations, "activation")}`, at: null, tone: "info", done: true });
  }
  if (FINISHED.has(status)) {
    steps.push({ label: sentence(stateLabel(status)), at: text(values.finished), tone: stateTone(status), done: true });
  } else if (status === "waiting") {
    steps.push({ label: text(values.waiting) ? `Waiting for ${text(values.waiting)}` : "Waiting", at: text(values.wake), tone: "info", done: false, due: true });
  } else if (status === "running") {
    steps.push({ label: "Running", at: null, tone: "accent", done: true });
  } else if (status === "compensating") {
    steps.push({ label: "Compensating", at: null, tone: "warn", done: true });
  } else if (status === "pending") {
    steps.push({ label: "Waits for a node to run it", at: null, tone: "info", done: false });
  } else {
    steps.push({ label: `${sentence(stateLabel(status))}: waits for an operator`, at: null, tone: "bad", done: true });
  }
  if (!FINISHED.has(status) && text(values.deadline)) {
    steps.push({ label: "Deadline", at: text(values.deadline), tone: "warn", done: false });
  }
  return (
    <ol className="lifecycle" aria-label="Where the run is">
      {steps.map((step, index) => (
        <li key={index} className={cx("tone-" + step.tone, !step.done && "pending")}>
          <span className="life-dot" aria-hidden="true" />
          <span className="life-label">{step.label}</span>
          {step.at ? <span className="life-at" title={absolute(step.at)}>{step.due ? <Due at={step.at} /> : <When at={step.at} />}</span> : null}
        </li>
      ))}
    </ol>
  );
}

/** The run's error: its type and message, with the stack trace folded away. */
function RunError({ error, status }: { error: CellValue | undefined; status: string }) {
  const value = text(error);
  if (!value) {
    return null;
  }
  const stopped = status === "cancelled" || status === "terminated";
  const [first = "", ...rest] = value.split("\n");
  const match = /^([\w$.]+(?:Exception|Error|Throwable|Failure|[A-Z]\w*))(?::\s?(.*))?$/.exec(first.trim());
  return (
    <Card
      title={stopped ? `Why it was ${status}` : FINISHED.has(status) ? "Failed with" : "Last error"}
      icon={stopped ? "alert" : "xCircle"}
      className={stopped ? "stopped-card" : "error-card"}
    >
      {value === HIDDEN ? <Value text={HIDDEN} /> : (
        <>
          {match ? (
            <div className="error-type"><strong>{match[1]?.split(".").pop()}</strong> <span className="muted mono small">{match[1]}</span></div>
          ) : null}
          <div className="error-message"><code className="mono">{match ? match[2] ?? "" : first}</code></div>
          {rest.length ? (
            <details className="stack">
              <summary><Icon name="chevronRight" size={13} /> Stack trace</summary>
              <pre>{rest.join("\n")}</pre>
            </details>
          ) : null}
        </>
      )}
    </Card>
  );
}

function Payload({ title, value, none }: { title: string; value: CellValue | undefined; none: string }) {
  const shown = text(value);
  return (
    <Card title={title}>
      {shown === HIDDEN ? <Value text={HIDDEN} /> : shown === null ? <span className="muted">{none}</span> : <CodeBlock text={shown} />}
    </Card>
  );
}

/** How a journal event reads: its icon, its tone and what it says it did. */
function describe(event: ViewRow, now: number): { icon: IconName; tone: Tone; label: string } {
  const v = event.values;
  const until = text(v.until);
  const past = until ? Date.parse(until) <= now : false;
  switch (v.kind) {
    case "step":
      if (String(v.name ?? "").startsWith("undo ")) {
        return v.failure ? { icon: "undo", tone: "bad", label: "Compensation failed" } : { icon: "undo", tone: "warn", label: "Compensated" };
      }
      return v.failure ? { icon: "xCircle", tone: "bad", label: "Step failed" } : { icon: "checkCircle", tone: "ok", label: "Step" };
    case "step_retry":
      return { icon: "refresh", tone: "warn", label: past ? "Step failed, retry due" : "Step failed, retries" };
    case "sleep":
      return { icon: "hourglass", tone: "info", label: past ? "Slept" : "Sleeps" };
    case "await":
      return { icon: "mail", tone: "info", label: "Waits for a signal" };
    case "signal":
      return { icon: "mail", tone: "ok", label: "Signal received" };
    case "timeout":
      return { icon: "clock", tone: "warn", label: "Gave up waiting for a signal" };
    case "now":
      return { icon: "clock", tone: "neutral", label: "Read the clock" };
    case "uuid":
      return { icon: "shuffle", tone: "neutral", label: "Made a UUID" };
    case "random":
      return { icon: "shuffle", tone: "neutral", label: "Seeded randomness" };
    case "version":
      return { icon: "layers", tone: "neutral", label: "Code version" };
    case "child":
      return { icon: "workflow", tone: "info", label: "Started a child run" };
    case "any":
      return { icon: "layers", tone: "info", label: "First of several finished" };
    case "compensation":
      return { icon: "undo", tone: "neutral", label: "Can be undone by" };
    case "publish":
      return { icon: "arrowRight", tone: "info", label: "Published" };
    default:
      return { icon: "more", tone: "neutral", label: sentence(String(v.kind ?? "event")) };
  }
}

/** The journal as a timeline, oldest first, ending with where the run is now. */
function Timeline({ events, status, values }: { events: ViewRow[]; status: string; values: Record<string, CellValue> }) {
  const [all, setAll] = useState(false);
  const now = Date.now();
  const earlier = all ? 0 : Math.max(0, events.length - SHOWN);
  const shown = events.slice(earlier);
  const finished = FINISHED.has(status);
  if (!events.length && finished) {
    return <span className="muted">Nothing was journaled.</span>;
  }
  return (
    <ol className="timeline">
      {earlier ? (
        <li className="tl-more">
          <button type="button" className="btn small ghost" onClick={() => setAll(true)}>Show the {plural(earlier, "earlier event")}</button>
        </li>
      ) : null}
      {shown.map(event => <TimelineEvent key={event.key} event={event} now={now} />)}
      {!finished ? <NowEvent status={status} values={values} /> : null}
    </ol>
  );
}

function TimelineEvent({ event, now }: { event: ViewRow; now: number }) {
  const v = event.values;
  const { icon, tone, label } = describe(event, now);
  const started = text(v.started);
  const ended = text(v.finished);
  const ms = started && ended ? Date.parse(ended) - Date.parse(started) : null;
  const attempts = number(v.attempts) ?? 1;
  const until = text(v.until);
  const recorded = text(v.recorded);
  return (
    <li className={cx("tl", "tone-" + tone)}>
      <span className="tl-icon" aria-hidden="true"><Icon name={icon} size={14} /></span>
      <div className="tl-body">
        <div className="tl-head">
          <span className="tl-label">{label}</span>
          {text(v.name) ? <code className="mono tl-name">{text(v.name)}</code> : null}
          <span className="tl-meta">
            {ms !== null && ms >= 1 && v.kind !== "await" && v.kind !== "sleep" ? <span title="From its first call to its result">{duration(ms)}</span> : null}
            {attempts > 1 && v.kind !== "any" ? <span>{plural(attempts, "attempt")}</span> : null}
            {v.kind === "any" ? <span>branch {attempts} won</span> : null}
            <span className="tl-at">{ended ? <When at={ended} /> : null}</span>
          </span>
        </div>
        {until ? <div className="tl-line muted" title={absolute(until)}>{untilText(String(v.kind), until, now)}</div>
          : v.kind === "await" ? <div className="tl-line muted">No timeout.</div> : null}
        {recorded ? <div className="tl-line"><code className="mono">{v.kind === "now" ? absolute(recorded) : v.kind === "version" ? `v${recorded}` : recorded}</code></div> : null}
        {v.result !== undefined && v.result !== null ? <EventValue value={v.result} type={text(v.type)} /> : null}
        {v.failure || v.error ? (
          <div className="tl-error">
            {v.failure ? <strong className="mono small">{String(v.failure).split(".").pop()}</strong> : null}
            {text(v.error) ? (text(v.error) === HIDDEN ? <> <Value text={HIDDEN} /></> : <EventText text={String(v.error)} />) : null}
          </div>
        ) : null}
      </div>
    </li>
  );
}

/** When a timed event ends, or ended: a sleep's wake, an await's timeout, a failed step's next attempt. */
function untilText(kind: string, until: string, now: number): ReactNode {
  const ahead = Date.parse(until) > now;
  const at = <When at={until} />;
  switch (kind) {
    case "step_retry":
      return ahead ? <>Next attempt {at}</> : <>Next attempt was due {at}</>;
    case "await":
      return ahead ? <>Times out {at}</> : <>Its timeout was due {at}</>;
    default:
      return ahead ? <>Wakes {at}</> : <>Woke {absolute(until)}</>;
  }
}

/** A step's result or a signal's payload: short ones inline, long ones folded. */
function EventValue({ value, type }: { value: CellValue; type: string | null }) {
  const shown = String(value);
  if (shown === HIDDEN) {
    return <div className="tl-line"><Value text={HIDDEN} /></div>;
  }
  return (
    <div className="tl-line tl-value">
      <Icon name="arrowRight" size={12} />
      <EventText text={shown} />
      {type ? <span className="muted small mono" title="Its type">{type.split(".").pop()}</span> : null}
    </div>
  );
}

function EventText({ text: value }: { text: string }) {
  if (!isLong(value) && value.length <= 120) {
    return <code className="mono">{value}</code>;
  }
  return (
    <details className="cell-long tl-long">
      <summary title="Show all of it">
        <Icon name="chevronRight" size={12} />
        <span className="cell-gist mono">{gist(value)}</span>
      </summary>
      <CodeBlock text={value} />
    </details>
  );
}

/** Where an unfinished run is now, after its last event. */
function NowEvent({ status, values }: { status: string; values: Record<string, CellValue> }) {
  const waiting = text(values.waiting);
  const wake = text(values.wake);
  const label = status === "waiting" ? (waiting ? `Waiting for ${waiting}` : "Waiting")
    : status === "running" ? "Running now"
    : status === "compensating" ? "Compensating now"
    : status === "pending" ? "Waits for a node to run it"
    : `${sentence(stateLabel(status))}: waits for an operator`;
  return (
    <li className={cx("tl", "tl-now", "tone-" + (NEEDS_OPERATOR.has(status) ? "bad" : status === "running" ? "accent" : "info"))}>
      <span className="tl-icon" aria-hidden="true"><Icon name={NEEDS_OPERATOR.has(status) ? "alert" : status === "waiting" ? "hourglass" : "play"} size={14} /></span>
      <div className="tl-body">
        <div className="tl-head">
          <span className="tl-label">{label}</span>
          <span className="tl-meta">{wake ? <span className="tl-at">{Date.parse(wake) > Date.now() ? <>wakes <When at={wake} /></> : <Due at={wake} />}</span> : null}</span>
        </div>
      </div>
    </li>
  );
}
