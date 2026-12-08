import type { ReactNode } from "react";
import { useOperations } from "../app/operations";
import { href, taskHref, topicHref } from "../app/router";
import { useFlow, useOverview, useTask } from "../api/queries";
import type { Task } from "../api/types";
import { CodeBlock } from "../components/Code";
import { Icon } from "../components/Icon";
import { Menu, type MenuItem } from "../components/Menu";
import { ProgressBar } from "../components/Progress";
import { Table } from "../components/Table";
import { When } from "../components/Time";
import { Card, cx, Empty, Kv, Loading, Notice, PageHeader, StateBadge, Value } from "../components/ui";
import { absolute, duration, HIDDEN, parseError, plural, sentence, shortType, stateLabel, took } from "../lib/format";

export function TaskPage({ id }: { id: string }) {
  const valid = /^\d+$/.test(id);
  const task = useTask(valid ? id : "0");
  const flow = useFlow(valid ? id : "0");
  const overview = useOverview();
  const operations = useOperations();
  if (!valid) {
    return <Notice tone="warn">A task id is a number.</Notice>;
  }
  if (task.error && !task.data) {
    const gone = "status" in task.error && task.error.status === 404;
    return (
      <>
        <PageHeader crumbs={[{ label: "Topics", href: href("topics") }]} title={`Task #${id}`} />
        <Notice tone={gone ? "info" : "bad"}>{gone ? "No such task. Finished tasks are deleted after their topic's retention." : task.error.message}</Notice>
      </>
    );
  }
  if (!task.data) {
    return <Loading />;
  }
  const data = task.data;
  const canMutate = overview.data?.canMutate !== false;
  const dead = !data.finished && data.state === "dead_letter";
  const waiting = data.state === "scheduled" || data.state === "retrying";
  const primary: MenuItem[] = [];
  const more: MenuItem[] = [];
  if (canMutate) {
    if (dead) {
      primary.push({ label: "Revive", icon: "refresh", onSelect: () => void operations.revive(data.topic, [data.id]) });
      if (data.payload !== HIDDEN) more.push({ label: "Edit payload and revive…", onSelect: () => void operations.editAndRevive(data) });
    }
    if (data.state === "suspended") primary.push({ label: "Release", icon: "play", onSelect: () => void operations.release(data.topic, [data.id]) });
    if (waiting) primary.push({ label: "Run now", icon: "bolt", onSelect: () => void operations.runNow(data.topic, [data.id]) });
    if (data.finished || dead) more.push({ label: "Replay as a new task…", onSelect: () => void operations.replay(data) });
    if (dead) more.push({ label: "Discard…", danger: true, separated: true, onSelect: () => void operations.discard(data.topic, [data.id]) });
    if (!data.finished && data.state !== "active") more.push({ label: "Cancel…", danger: true, separated: !dead, onSelect: () => void operations.cancel(data.topic, [data.id]) });
    if (data.state === "active" && !data.cancelRequestedAt) more.push({ label: "Stop and cancel…", danger: true, onSelect: () => void operations.cancel(data.topic, [data.id], true) });
  }
  const hidden = [data.payload, data.output].includes(HIDDEN) || Object.values(data.headers ?? {}).includes(HIDDEN);
  const error = parseError(data.error);
  const ms = took(data);
  const headers = Object.entries(data.headers ?? {});
  const related = flow.data?.tasks ?? [];
  return (
    <>
      <PageHeader
        crumbs={[{ label: "Topics", href: href("topics") }, { label: data.topic, href: topicHref(data.topic) }]}
        title={<>Task <span className="mono">#{data.id}</span></>}
        badges={<StateBadge state={data.state} />}
        actions={primary.length || more.length ? (
          <>
            {primary.map((item, index) => (
              <button key={index} type="button" className={cx("btn", index === 0 && "primary")} onClick={item.onSelect}>
                {item.icon ? <Icon name={item.icon} /> : null} {item.label}
              </button>
            ))}
            <Menu items={more} small={false} label="More on this task" />
          </>
        ) : null}
        subtitle={<><code className="mono">{data.identifier}</code> in <a href={topicHref(data.topic)}>{data.topic}</a></>}
      />
      {hidden ? <Notice tone="info" icon="lock">Payloads, outputs and error messages are hidden by <code className="mono">management.endpoint.tasks.show-values</code>. Error types are still shown.</Notice> : null}
      <Lifecycle task={data} />
      {data.state === "active" && data.cancelRequestedAt ? (
        <Notice tone="warn" icon="xCircle">
          Asked to stop <When at={data.cancelRequestedAt} />. Its handler has been told; the task finishes as cancelled once the handler returns.
        </Notice>
      ) : null}
      {data.state === "active" && data.progress ? <Card title="Progress"><ProgressBar progress={data.progress} /></Card> : null}
      <div className="task-grid">
        <div className="task-main">
          {error ? (
            <Card title={data.finished && data.state !== "failed" ? "Last error" : "Error"} icon="xCircle" className="error-card">
              <div className="error-type">{error.type ? <><strong>{shortType(error.type)}</strong> <span className="muted mono small">{error.type}</span></> : null}</div>
              {error.message !== undefined ? <div className="error-message">{error.message === HIDDEN ? <Value text={HIDDEN} /> : <CodeBlock text={String(error.message)} />}</div> : null}
              {error.stack || error.stackTrace ? (
                <details className="stack">
                  <summary><Icon name="chevronRight" size={13} /> Stack trace</summary>
                  <pre>{stackText(error.stack ?? error.stackTrace)}</pre>
                </details>
              ) : null}
            </Card>
          ) : null}
          <Card title="Payload" meta={data.payloadType ? <code className="mono muted small">{data.payloadType}</code> : null}>
            {data.payload === HIDDEN ? <Value text={HIDDEN} /> : data.payload === null ? <span className="muted">No payload.</span> : <CodeBlock text={data.payload} />}
          </Card>
          {data.output !== null && data.output !== undefined ? (
            <Card title="Output">{data.output === HIDDEN ? <Value text={HIDDEN} /> : <CodeBlock text={data.output} />}</Card>
          ) : null}
        </div>
        <div className="task-side">
          <Card title="Details">
            <Kv items={[
              ["State", <StateBadge state={data.state} />],
              ["Attempts", data.attempt.toLocaleString()],
              ["Failures", data.failures ? <>{data.failures.toLocaleString()}{data.firstFailedAt ? <>, first <When at={data.firstFailedAt} /></> : null}</> : "none"],
              ["Pushed", <When at={data.createdAt} />],
              ...(data.finished ? [["Finished", <When at={data.completedAt} />] as [string, ReactNode], ["Took", ms === null ? "—" : duration(ms)] as [string, ReactNode]]
                : [["Runs", dead ? "when revived" : data.state === "active" ? "now" : data.state === "suspended" ? "when released" : <When at={data.runAt} />] as [string, ReactNode]]),
              ...(data.expiresAt ? [["Expires", <When at={data.expiresAt} />] as [string, ReactNode]] : []),
              ["Priority", data.priority.toLocaleString()],
              ["Node", data.node === null ? "—" : `#${data.node}`],
              ["Reference", data.reference ? <code className="mono">{data.reference}</code> : "—"],
              ["Group", data.group ? <code className="mono">{data.group}</code> : "—"],
              ...(data.previousOutcome ? [["Before", data.previousOutcome] as [string, ReactNode]] : []),
            ]} />
          </Card>
          <Card title="Headers" meta={<span className="muted">{headers.length || ""}</span>} flush={headers.length > 0}>
            {headers.length ? (
              <Table
                dense
                columns={[
                  { key: "name", header: "Name", cell: ([name]) => <code className="mono">{name}</code> },
                  { key: "value", header: "Value", className: "wrap", cell: ([, value]) => <Value text={value} mono /> },
                ]}
                rows={headers}
                rowKey={([name]) => name}
              />
            ) : <span className="muted">No headers.</span>}
          </Card>
        </div>
      </div>
      {related.length > 1 ? <FlowTree tasks={related} current={data.id} truncated={Boolean(flow.data?.truncated)} rootId={flow.data?.rootId ?? data.id} /> : null}
    </>
  );
}

function stackText(stack: string | string[] | undefined): string {
  return Array.isArray(stack) ? stack.join("\n") : String(stack ?? "");
}

/** Pushed, failed, waits or ran, finished: the task's life in one line. */
function Lifecycle({ task }: { task: Task }) {
  const steps: { label: string; at: string | null; tone: string; done: boolean }[] = [
    { label: "Pushed", at: task.createdAt, tone: "info", done: true },
  ];
  if (task.firstFailedAt) {
    steps.push({ label: `First failed${task.failures > 1 ? `, ${plural(task.failures, "failure")}` : ""}`, at: task.firstFailedAt, tone: "warn", done: true });
  }
  if (task.finished) {
    steps.push({ label: sentence(stateLabel(task.state)), at: task.completedAt, tone: task.state === "succeeded" ? "ok" : task.state === "failed" ? "bad" : "warn", done: true });
  } else if (task.state === "dead_letter") {
    steps.push({ label: "Dead letter: waits for an operator", at: null, tone: "bad", done: true });
  } else if (task.state === "active") {
    const share = task.progress?.fraction;
    steps.push({ label: `Running, attempt ${task.attempt}${share === null || share === undefined ? "" : `, ${Math.round(share * 100)}% done`}`, at: null, tone: "accent", done: true });
  } else if (task.state === "suspended") {
    steps.push({ label: "Suspended until released", at: null, tone: "warn", done: false });
  } else {
    steps.push({ label: task.state === "retrying" ? `Retries, attempt ${task.attempt + 1}` : "Runs", at: task.runAt, tone: task.state === "retrying" ? "warn" : "info", done: false });
  }
  return (
    <ol className="lifecycle" aria-label="What happened to it">
      {steps.map((step, index) => (
        <li key={index} className={cx("tone-" + step.tone, !step.done && "pending")}>
          <span className="life-dot" aria-hidden="true" />
          <span className="life-label">{step.label}</span>
          {step.at ? <span className="life-at" title={absolute(step.at)}><When at={step.at} /></span> : null}
        </li>
      ))}
    </ol>
  );
}

/** The tasks of the flow this one is in, as a tree under the root. */
function FlowTree({ tasks, current, truncated, rootId }: { tasks: Task[]; current: number; truncated: boolean; rootId: number }) {
  const children = new Map<number | null, Task[]>();
  const ids = new Set(tasks.map(task => task.id));
  for (const task of tasks) {
    const parent = task.parentId !== null && ids.has(task.parentId) ? task.parentId : null;
    children.set(parent, [...(children.get(parent) ?? []), task]);
  }
  const rows: { task: Task; depth: number }[] = [];
  const walk = (parent: number | null, depth: number) => {
    for (const task of (children.get(parent) ?? []).sort((a, b) => a.id - b.id)) {
      rows.push({ task, depth });
      walk(task.id, depth + 1);
    }
  };
  walk(null, 0);
  return (
    <Card title="Flow" icon="workflow" meta={<span className="muted">{plural(tasks.length, "task")} from root #{rootId}{truncated ? ", the first shown" : ""}</span>} flush>
      <Table
        dense
        columns={[
          {
            key: "task",
            header: "Task",
            cell: ({ task, depth }) => (
              <span className="tree" data-depth={Math.min(depth, 8)}>
                {depth ? <span className="tree-branch" aria-hidden="true">└</span> : null}
                <a href={taskHref(task.id)} className="mono">#{task.id}</a>
                {task.id === current ? <span className="muted small"> (this)</span> : null}
              </span>
            ),
          },
          { key: "topic", header: "Topic", cell: ({ task }) => <a href={topicHref(task.topic)}>{task.topic}</a> },
          { key: "identifier", header: "Identifier", className: "wrap", optional: true, cell: ({ task }) => <code className="mono">{task.identifier}</code> },
          { key: "state", header: "State", cell: ({ task }) => <StateBadge state={task.state} /> },
          { key: "when", header: "Finished", cell: ({ task }) => <When at={task.completedAt} empty={task.finished ? "—" : "not yet"} /> },
        ]}
        rows={rows}
        rowKey={({ task }) => task.id}
        rowHref={({ task }) => (task.id === current ? null : taskHref(task.id))}
        rowClass={({ task }) => (task.id === current ? "selected" : null)}
        empty={<Empty title="No related tasks." />}
      />
    </Card>
  );
}
