import type { ReactNode } from "react";
import { useOperations } from "../app/operations";
import type { CellValue, DetailTable, ViewAction, ViewColumn, ViewDetail, ViewRow } from "../api/types";
import { useOverview } from "../api/queries";
import { Icon, type IconName } from "./Icon";
import { Menu, type MenuItem } from "./Menu";
import { Table } from "./Table";
import { Cell } from "./ViewTable";
import { Card, cx, Empty, Kv } from "./ui";

/** Whether a field has something to show. */
export function present(value: CellValue | undefined): boolean {
  return value !== null && value !== undefined && value !== "";
}

/** A row's fields that have values, label and value, as a definition list. */
export function Fields({ fields, values, skip = [] }: { fields: ViewColumn[]; values: Record<string, CellValue>; skip?: string[] }) {
  const shown = fields.filter(field => !skip.includes(field.key) && present(values[field.key]));
  if (!shown.length) {
    return <span className="muted">Nothing more to show.</span>;
  }
  return <Kv items={shown.map(field => [field.label, <Cell kind={field.kind} value={values[field.key]} />] as [ReactNode, ReactNode])} />;
}

/** A table on a row's page, drawn by its columns' kinds. */
export function DetailTableView({ table, empty }: { table: DetailTable; empty?: string }) {
  return (
    <Table<ViewRow>
      dense
      columns={table.columns.map(column => ({
        key: column.key,
        header: column.label,
        cell: row => <Cell kind={column.kind} value={row.values[column.key]} />,
        align: typeof table.rows.find(row => row.values[column.key] !== undefined)?.values[column.key] === "number" ? "right" : undefined,
      }))}
      rows={table.rows}
      rowKey={row => row.key}
      empty={<Empty title={empty ?? "Nothing here."} />}
    />
  );
}

/** A table as a card with its note under it. */
export function DetailTableCard({ table, icon, empty }: { table: DetailTable; icon?: Parameters<typeof Card>[0]["icon"]; empty?: string }) {
  return (
    <Card title={table.title} icon={icon} meta={<span className="muted">{table.rows.length || ""}</span>} flush footer={table.note ? <span className="muted small">{table.note}</span> : null}>
      <DetailTableView table={table} empty={empty} />
    </Card>
  );
}

/**
 * The actions a row's page offers: those named first as buttons, the first of them primary, the
 * rest in a menu, the dangerous ones last.
 */
export function DetailActions({ detail, first = [], danger = [], icons = {}, what }: {
  detail: ViewDetail;
  first?: string[];
  danger?: string[];
  icons?: Record<string, IconName>;
  what: string;
}) {
  const operations = useOperations();
  const { data } = useOverview();
  const actions = new Map((detail.view?.actions ?? []).map(action => [action.name, action]));
  const offered = (detail.actions ?? []).map(name => actions.get(name)).filter((action): action is ViewAction => Boolean(action));
  if (data?.canMutate === false || !offered.length) {
    return null;
  }
  const run = (action: ViewAction) => void operations.extensionAction(detail.name, action, { key: detail.key }, what);
  const label = (action: ViewAction) => action.label + (action.parameters?.length || action.confirm ? "…" : "");
  const buttons = (first.length ? offered.filter(action => first.includes(action.name)) : offered.slice(0, 1))
    .sort((a, b) => first.indexOf(a.name) - first.indexOf(b.name));
  const rest = offered.filter(action => !buttons.includes(action));
  const items: MenuItem[] = rest
    .sort((a, b) => Number(danger.includes(a.name)) - Number(danger.includes(b.name)))
    .map((action, index, all) => ({
      label: label(action),
      danger: danger.includes(action.name),
      separated: danger.includes(action.name) && index > 0 && !danger.includes(all[index - 1]?.name ?? ""),
      onSelect: () => run(action),
    }));
  return (
    <>
      {buttons.map((action, index) => (
        <button key={action.name} type="button" className={cx("btn", index === 0 && "primary")} onClick={() => run(action)}>
          {icons[action.name] ? <Icon name={icons[action.name] as IconName} /> : null} {label(action)}
        </button>
      ))}
      {items.length ? <Menu items={items} small={false} label="More actions" /> : null}
    </>
  );
}
