import { useState, type FormEvent } from "react";
import { topicHref } from "../app/router";
import { hasView, runHref } from "../app/views";
import { useExtension, useOverview } from "../api/queries";
import type { CellValue, ViewRow } from "../api/types";
import { Bars, hourLabels } from "../components/Bars";
import { Icon } from "../components/Icon";
import { Due } from "../components/Time";
import { ViewTable } from "../components/ViewTable";
import { Card, cx, Empty, Loading, Notice, PageHeader, Segmented } from "../components/ui";
import { plural, stateTone } from "../lib/format";

const IN_FLIGHT = ["pending", "running", "waiting", "compensating"];
/** Runs that stopped and wait for an operator. */
const NEEDS_OPERATOR = ["stuck", "compensation_failed"];
/** How runs finish, as the last day's counts give them. */
const ENDINGS = ["completed", "failed", "cancelled", "terminated"];

type Filter = "all" | "operator" | "failed" | "flight";
const FILTERS: Record<Filter, (status: string) => boolean> = {
  all: () => true,
  operator: status => NEEDS_OPERATOR.includes(status),
  failed: status => status === "failed",
  flight: status => IN_FLIGHT.includes(status),
};

function count(value: CellValue | undefined): number {
  return typeof value === "number" ? value : 0;
}

function series(value: CellValue | undefined): number[] {
  return Array.isArray(value) ? value.map(each => (typeof each === "number" ? each : 0)) : [];
}

/** Workflows: each one's runs in flight and finished over the last day, and the runs that need a look. */
export function WorkflowsPage() {
  const overview = useOverview();
  const flows = useExtension("flows", hasView(overview.data, "flows"));
  const runs = useExtension("flow-runs", hasView(overview.data, "flow-runs"));
  const [filter, setFilter] = useState<Filter>("all");
  const [workflow, setWorkflow] = useState<string | null>(null);
  if (overview.data && !hasView(overview.data, "flows")) {
    return <Notice tone="info">No workflows here: this node has no <code className="mono">pgtasks-flow</code> extension installed.</Notice>;
  }
  if (!flows.data) {
    return flows.error ? <Notice tone="bad">{flows.error.message}</Notice> : <Loading />;
  }
  const workflows = flows.data.rows ?? [];
  const all = runs.data?.rows ?? [];
  const mine = workflow ? all.filter(row => row.values.workflow === workflow) : all;
  const shown = mine.filter(row => FILTERS[filter](String(row.values.status ?? "")));
  const counted = (which: Filter) => mine.filter(row => FILTERS[which](String(row.values.status ?? ""))).length;
  const show = (name: string, which: Filter) => {
    setWorkflow(workflows.length > 1 ? name : null);
    setFilter(which);
    document.getElementById("runs")?.scrollIntoView({ behavior: "smooth", block: "start" });
  };
  return (
    <>
      <PageHeader
        title="Workflows"
        actions={<FindRun />}
        subtitle="Each workflow's runs in flight, the runs that wait for an operator, and how runs finished over the last 24 hours. A run opens with its journal and the tasks that drove it."
      />
      {flows.data.error ? <Notice tone="warn">The workflows view failed: <code className="mono">{flows.data.error}</code></Notice> : null}
      <div className="workflow-grid">
        {workflows.map(row => <WorkflowCard key={row.key} row={row} onShow={which => show(row.key, which)} />)}
        {!workflows.length ? <Card><Empty icon="workflow" title="No workflow registered on this node." /></Card> : null}
      </div>
      {runs.data ? (
        <div id="runs" className="anchor">
          <Card
            title={runs.data.title}
            icon="layers"
            meta={workflow ? (
              <button type="button" className="chip" onClick={() => setWorkflow(null)} title="Show every workflow's runs">
                {workflow} <Icon name="close" size={12} />
              </button>
            ) : null}
            actions={
              <Segmented
                plain
                label="Which runs"
                value={filter}
                onChange={setFilter}
                options={[
                  { value: "all", label: "All", count: mine.length },
                  { value: "operator", label: "Need an operator", count: counted("operator"), tone: counted("operator") ? "bad" : undefined },
                  { value: "failed", label: "Failed", count: counted("failed") },
                  { value: "flight", label: "In flight", count: counted("flight") },
                ]}
              />
            }
            flush
            footer={runs.data.note ? <span className="muted small">{runs.data.note}</span> : null}
          >
            <ViewTable
              view={{ ...runs.data, rows: shown }}
              empty={filter === "operator" ? "No run waits for an operator." : filter === "failed" ? "No failed run is kept." : filter === "flight" ? "No run in flight." : "No run is stuck, failed or unfinished."}
              hide={workflows.length === 1 || workflow ? ["workflow"] : []}
              render={{
                run: value => <a href={runHref(String(value))} className="mono">#{String(value)}</a>,
                wake: value => (value ? <Due at={String(value)} /> : null),
              }}
            />
          </Card>
        </div>
      ) : null}
    </>
  );
}

/** Opens a run by its id or as workflow/key. */
function FindRun() {
  const [text, setText] = useState("");
  const submit = (event: FormEvent) => {
    event.preventDefault();
    const value = text.trim().replace(/^#/, "");
    if (value) {
      location.hash = runHref(value);
    }
  };
  return (
    <form className="find-run" role="search" onSubmit={submit}>
      <Icon name="search" />
      <label className="sr-only" htmlFor="find-run">Find a run by its id, or as workflow/key</label>
      <input id="find-run" value={text} onChange={event => setText(event.target.value)} placeholder="Run id or workflow/key" autoComplete="off" spellCheck={false} />
      <button type="submit" className="btn small" disabled={!text.trim()}>Open</button>
    </form>
  );
}

function WorkflowCard({ row, onShow }: { row: ViewRow; onShow: (filter: Filter) => void }) {
  const v = row.values;
  const topic = v.topic ? String(v.topic) : null;
  const flight = IN_FLIGHT.map(status => ({ status, runs: count(v[status]) })).filter(each => each.runs > 0);
  const inFlight = flight.reduce((sum, each) => sum + each.runs, 0);
  const needs = NEEDS_OPERATOR.reduce((sum, status) => sum + count(v[status]), 0);
  const day = Object.fromEntries(ENDINGS.map(status => [status, count(v["day-" + status])]));
  const finished = ENDINGS.reduce((sum, status) => sum + (day[status] ?? 0), 0);
  const completed = day.completed ?? 0;
  const rate = finished ? Math.floor((completed / finished) * 1000) / 10 : null;
  const hourly = series(v.hourly);
  const failed = series(v["hourly-failed"]);
  return (
    <section className={cx("card", "workflow-card", needs > 0 && "needs-operator")}>
      <header className="card-head">
        <h2 className="card-title"><Icon name="workflow" /> {String(v.workflow)}</h2>
        <div className="card-meta muted">v{String(v.version ?? "?")}</div>
        {topic ? <div className="card-actions"><a className="btn small ghost" href={topicHref(topic)} title="Its driver tasks' topic">{topic}</a></div> : null}
      </header>
      <div className="card-body">
        <div className="wf-stats">
          <button type="button" className="wf-stat" onClick={() => onShow("flight")} title="Show the runs in flight">
            <strong>{inFlight.toLocaleString()}</strong>
            <span>in flight</span>
          </button>
          <button type="button" className={cx("wf-stat", needs > 0 && "tone-bad")} onClick={() => onShow("operator")} title="Show the runs that wait for an operator">
            <strong>{needs.toLocaleString()}</strong>
            <span>{needs === 1 ? "needs" : "need"} an operator</span>
          </button>
          <div className={cx("wf-stat", rate !== null && rate < 100 && (day.failed ?? 0) > 0 && "tone-warn")} title={finished ? `${completed.toLocaleString()} of ${finished.toLocaleString()} finished runs completed` : "No run finished in the last 24 hours"}>
            <strong>{rate === null ? "—" : `${rate}%`}</strong>
            <span>completed in 24&nbsp;h</span>
          </div>
        </div>
        {flight.length ? (
          <div className="status-counts">
            {flight.map(each => (
              <span key={each.status} className={"status-count tone-" + stateTone(each.status)}>
                <strong>{each.runs.toLocaleString()}</strong> {each.status}
              </span>
            ))}
          </div>
        ) : null}
        <figure className="wf-chart">
          <Bars series={hourly} over={failed} labels={hourLabels(hourly.length || 24)} label={`Runs finished per hour over the last 24 hours: ${completed} completed, ${day.failed ?? 0} failed`} height={44} className="wf-bars" />
          <figcaption className="wf-axis"><span>24 h ago</span><span>now</span></figcaption>
        </figure>
        <div className="wf-day">
          {finished ? (
            ENDINGS.filter(status => day[status]).map(status => (
              <span key={status} className={"wf-ending tone-" + stateTone(status)}>
                <span className="dot" aria-hidden="true" /> {(day[status] ?? 0).toLocaleString()} {status}
              </span>
            ))
          ) : <span className="muted">No run finished in the last 24 hours.</span>}
          {finished ? <span className="muted">{plural(finished, "run")} in 24 h</span> : null}
        </div>
      </div>
    </section>
  );
}
