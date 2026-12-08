import type { ReactNode } from "react";
import { useOperations } from "../app/operations";
import { taskHref, topicHref } from "../app/router";
import { detailHref } from "../app/views";
import type { CellValue, ExtensionView, ViewAction, ViewColumn, ViewRow } from "../api/types";
import { useOverview } from "../api/queries";
import { Menu } from "./Menu";
import { Table, type Column } from "./Table";
import { When } from "./Time";
import { Icon } from "./Icon";
import { Bars } from "./Bars";
import { Badge, cx, Empty, Notice, Value } from "./ui";
import { gist, HIDDEN, isLong, stateLabel, stateTone } from "../lib/format";

/** A value of an extension's row, drawn as its column says. */
export function Cell({ kind, value }: { kind: ViewColumn["kind"]; value: CellValue | undefined }) {
  if (value === null || value === undefined || value === "") {
    return <span className="muted">—</span>;
  }
  if (value === HIDDEN) {
    return <Value text={HIDDEN} />;
  }
  if (kind === "series" && Array.isArray(value)) {
    const numbers = value.map(each => (typeof each === "number" ? each : 0));
    return <Bars series={numbers} label={`${numbers.reduce((a, b) => a + b, 0).toLocaleString()} in all`} />;
  }
  if (Array.isArray(value)) {
    return (
      <span className="cell-list">
        {value.map((each, index) => <Cell key={index} kind={kind} value={each} />)}
      </span>
    );
  }
  if (typeof value === "string" && kind !== "time" && kind !== "topic" && isLong(value)) {
    return <LongText text={value} mono={kind === "code"} />;
  }
  switch (kind) {
    case "time":
      return <When at={String(value)} />;
    case "topic":
      return <a href={topicHref(String(value))}>{String(value)}</a>;
    case "code":
      return <code className={cx("mono", String(value).length <= 40 && "nowrap")}>{String(value)}</code>;
    case "flag":
      return value ? <Badge tone="info" dot={false}>yes</Badge> : <span className="muted">no</span>;
    case "status":
      return <Badge tone={stateTone(String(value))}>{stateLabel(String(value))}</Badge>;
    case "task":
      return <a href={taskHref(String(value))} className="mono">#{String(value)}</a>;
    default:
      return <>{typeof value === "number" ? value.toLocaleString() : String(value)}</>;
  }
}

/** A long value as its gist on one line, opened to the whole of it. */
function LongText({ text, mono }: { text: string; mono: boolean }) {
  return (
    <details className="cell-long">
      <summary title="Show all of it">
        <Icon name="chevronRight" size={12} />
        <span className={cx("cell-gist", mono && "mono")}>{gist(text)}</span>
      </summary>
      <pre>{text}</pre>
    </details>
  );
}

/** The actions a row offers now, as buttons when there are one or two, else as a menu. */
export function RowActions({ view, row, actions, what }: { view: string; row: ViewRow; actions: Map<string, ViewAction>; what: string }) {
  const operations = useOperations();
  const offered = row.actions.map(name => actions.get(name)).filter((action): action is ViewAction => Boolean(action));
  if (!offered.length) {
    return null;
  }
  const run = (action: ViewAction) => operations.extensionAction(view, action, { key: row.key }, what);
  if (offered.length <= 2) {
    return (
      <span className="row-actions">
        {offered.map(action => (
          <button key={action.name} type="button" className="btn small" onClick={() => run(action)}>
            {action.label}
            {action.parameters?.length || action.confirm ? "…" : ""}
          </button>
        ))}
      </span>
    );
  }
  return <Menu items={offered.map(action => ({ label: action.label + (action.parameters?.length || action.confirm ? "…" : ""), onSelect: () => run(action) }))} />;
}

/** Any extension's view: its columns, its rows, and the actions each row offers. */
export function ViewTable({ view, empty, hide = [], render = {} }: {
  view: ExtensionView;
  empty?: string;
  hide?: string[];
  /** Cells drawn otherwise than their kind says, by column key. */
  render?: Record<string, (value: CellValue | undefined, row: ViewRow) => ReactNode>;
}) {
  const { data } = useOverview();
  if (view.error) {
    return <Notice tone="warn">This view failed: <code className="mono">{view.error}</code></Notice>;
  }
  const canMutate = data?.canMutate !== false;
  const actions = new Map((view.actions ?? []).map(action => [action.name, action]));
  const columns: Column<ViewRow>[] = (view.columns ?? []).filter(column => !hide.includes(column.key)).map(column => ({
    key: column.key,
    header: column.label,
    cell: row => render[column.key]?.(row.values[column.key], row) ?? <Cell kind={column.kind} value={row.values[column.key]} />,
    align: typeof (view.rows ?? []).find(row => row.values[column.key] !== undefined)?.values[column.key] === "number" ? "right" : undefined,
  }));
  if (canMutate && actions.size) {
    columns.push({
      key: "__actions",
      header: <span className="sr-only">Actions</span>,
      className: "actions-cell",
      cell: row => <RowActions view={view.name} row={row} actions={actions} what={row.key} />,
    });
  }
  return (
    <Table
      columns={columns}
      rows={view.rows ?? []}
      rowKey={row => row.key}
      rowHref={view.detail ? row => detailHref(view.name, row.key) : undefined}
      empty={<Empty title={empty ?? "Nothing here."} />}
    />
  );
}
