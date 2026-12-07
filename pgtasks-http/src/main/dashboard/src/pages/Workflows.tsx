import { topicHref } from "../app/router";
import { hasView } from "../app/views";
import { useExtension, useOverview } from "../api/queries";
import type { ViewRow } from "../api/types";
import { Icon } from "../components/Icon";
import { ViewTable } from "../components/ViewTable";
import { Badge, Card, Empty, Loading, Notice, PageHeader } from "../components/ui";
import { type Tone } from "../lib/format";

const STATUS_TONES: Record<string, Tone> = {
  pending: "info",
  running: "accent",
  waiting: "info",
  compensating: "warn",
  failed: "bad",
  cancelled: "warn",
  terminated: "warn",
  stuck: "bad",
  compensation_failed: "bad",
};

/** Workflows: runs by status per workflow, the runs that need a look, and a run's journal. */
export function WorkflowsPage() {
  const overview = useOverview();
  const flows = useExtension("flows", hasView(overview.data, "flows"));
  const runs = useExtension("flow-runs", hasView(overview.data, "flow-runs"));
  const journal = useExtension("flow-journal", hasView(overview.data, "flow-journal"));
  if (overview.data && !hasView(overview.data, "flows")) {
    return <Notice tone="info">No workflows here: this node has no <code className="mono">pgtasks-flow</code> extension installed.</Notice>;
  }
  if (!flows.data) {
    return flows.error ? <Notice tone="bad">{flows.error.message}</Notice> : <Loading />;
  }
  const columns = flows.data.columns ?? [];
  const statuses = columns.filter(column => !["workflow", "topic", "version"].includes(column.key));
  const workflows = flows.data.rows ?? [];
  return (
    <>
      <PageHeader title="Workflows" subtitle="The runs of each workflow on this node that have not completed, by status. Stuck and failed runs wait for an operator under Workflow runs." />
      {flows.data.error ? <Notice tone="warn">The workflows view failed: <code className="mono">{flows.data.error}</code></Notice> : null}
      <div className="workflow-grid">
        {workflows.map(row => <WorkflowCard key={row.key} row={row} statuses={statuses} />)}
        {!workflows.length ? <Card><Empty icon="workflow" title="No workflow registered on this node." /></Card> : null}
      </div>
      {runs.data ? (
        <Card title={runs.data.title} icon="layers" meta={<span className="muted">{(runs.data.rows ?? []).length || ""}</span>} flush footer={runs.data.note ? <span className="muted small">{runs.data.note}</span> : null}>
          <ViewTable
            view={runs.data}
            empty="No run is stuck, failed or unfinished."
            hide={workflows.length === 1 ? ["workflow"] : []}
            render={{ status: value => (value ? <Badge tone={STATUS_TONES[String(value)] ?? "neutral"}>{String(value).replace(/_/g, " ")}</Badge> : null) }}
          />
        </Card>
      ) : null}
      {journal.data && (journal.data.rows?.length || (journal.data.note && !journal.data.note.startsWith("Choose"))) ? (
        <Card title={journal.data.title} icon="history" flush footer={journal.data.note ? <span className="muted small">{journal.data.note}</span> : null}>
          <ViewTable view={journal.data} empty="Nothing journaled." />
        </Card>
      ) : null}
    </>
  );
}

function WorkflowCard({ row, statuses }: { row: ViewRow; statuses: { key: string; label: string }[] }) {
  const counts = statuses.map(status => ({ ...status, count: typeof row.values[status.key] === "number" ? (row.values[status.key] as number) : 0 }));
  const busy = counts.filter(each => each.count > 0);
  const topic = row.values.topic ? String(row.values.topic) : null;
  return (
    <section className="card workflow-card">
      <header className="card-head">
        <h2 className="card-title"><Icon name="workflow" /> {String(row.values.workflow)}</h2>
        <div className="card-meta muted">v{String(row.values.version ?? "?")}</div>
        {topic ? <div className="card-actions"><a className="btn small ghost" href={topicHref(topic)}>{topic}</a></div> : null}
      </header>
      <div className="card-body">
        {busy.length ? (
          <div className="status-counts">
            {busy.map(each => (
              <span key={each.key} className={"status-count tone-" + (STATUS_TONES[each.key] ?? "neutral")}>
                <strong>{each.count.toLocaleString()}</strong> {each.label.toLowerCase()}
              </span>
            ))}
          </div>
        ) : <span className="muted">No run in flight, and none failed.</span>}
      </div>
    </section>
  );
}

