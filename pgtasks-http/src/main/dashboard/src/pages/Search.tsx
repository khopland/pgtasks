import { useState } from "react";
import { taskHref, topicHref } from "../app/router";
import { useSearch } from "../api/queries";
import type { Task } from "../api/types";
import { Table } from "../components/Table";
import { When } from "../components/Time";
import { Card, Empty, Loading, Notice, PageHeader, Segmented, StateBadge } from "../components/ui";

/** Tasks of every topic with a reference or an identifier, newest first. */
export function SearchPage({ text }: { text: string }) {
  const [by, setBy] = useState<"reference" | "identifier">("identifier");
  const [before, setBefore] = useState<(number | null)[]>([null]);
  const identifier = useSearch("identifier", text, by === "identifier" ? before[before.length - 1] ?? null : null);
  const reference = useSearch("reference", text, by === "reference" ? before[before.length - 1] ?? null : null);
  const current = by === "identifier" ? identifier : reference;
  const tasks = current.data?.tasks ?? [];
  const count = (page: typeof identifier) => (page.data ? page.data.tasks.length + (page.data.next ? "+" : "") : null);
  return (
    <>
      <PageHeader title={<>Tasks matching <code className="mono">{text}</code></>} subtitle="Queued, finished and archived tasks of every topic, newest first." />
      <Card flush>
        <div className="toolbar">
          <Segmented
            label="Match by"
            value={by}
            onChange={value => { setBy(value); setBefore([null]); }}
            options={[
              { value: "identifier", label: <>Identifier {count(identifier) !== null ? <span className="segment-count">{count(identifier)}</span> : null}</> },
              { value: "reference", label: <>Reference {count(reference) !== null ? <span className="segment-count">{count(reference)}</span> : null}</> },
            ]}
          />
        </div>
        {current.error ? <Notice tone="bad">{current.error.message}</Notice> : null}
        {current.isLoading ? <Loading /> : (
          <Table<Task>
            columns={[
              { key: "id", header: "Task", cell: task => <a href={taskHref(task.id)} className="mono">#{task.id}</a> },
              { key: "topic", header: "Topic", cell: task => <a href={topicHref(task.topic)}>{task.topic}</a> },
              { key: "identifier", header: "Identifier", className: "wrap", cell: task => <code className="mono">{task.identifier}</code> },
              { key: "state", header: "State", cell: task => <StateBadge state={task.state} /> },
              { key: "reference", header: "Reference", className: "wrap", optional: true, cell: task => task.reference ? <code className="mono">{task.reference}</code> : <span className="muted">—</span> },
              { key: "created", header: "Pushed", cell: task => <When at={task.createdAt} /> },
              { key: "completed", header: "Finished", optional: true, cell: task => <When at={task.completedAt} empty={task.finished ? "—" : "not yet"} /> },
            ]}
            rows={tasks}
            rowKey={task => task.id}
            rowHref={task => taskHref(task.id)}
            empty={<Empty icon="search" title={`No task has this ${by}.`}>Identifiers and references match exactly. {by === "identifier" ? "Try the reference." : "Try the identifier."}</Empty>}
          />
        )}
        {before.length > 1 || current.data?.next ? (
          <div className="pager">
            <button type="button" className="btn small" disabled={before.length <= 1} onClick={() => setBefore(before.slice(0, -1))}>Newer</button>
            <button type="button" className="btn small" disabled={!current.data?.next} onClick={() => current.data?.next && setBefore([...before, current.data.next])}>Older</button>
            <span className="muted small">Page {before.length}</span>
          </div>
        ) : null}
      </Card>
    </>
  );
}
