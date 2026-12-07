import type { MouseEvent, ReactNode } from "react";
import { cx } from "./ui";

export interface Column<T> {
  key: string;
  header: ReactNode;
  cell: (row: T) => ReactNode;
  align?: "right" | "left";
  className?: string;
  /** Hidden on narrow screens. */
  optional?: boolean;
}

/**
 * A table whose rows may lead somewhere: a click on a row (not on a link, button or field in it)
 * follows rowHref. Its first link stays the keyboard's way there.
 */
export function Table<T>({ columns, rows, rowKey, rowHref, rowClass, empty, caption, dense }: {
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T) => string | number;
  rowHref?: (row: T) => string | null;
  rowClass?: (row: T) => string | null | undefined;
  empty?: ReactNode;
  caption?: string;
  dense?: boolean;
}) {
  if (!rows.length && empty) {
    return <>{empty}</>;
  }
  const follow = (row: T) => (event: MouseEvent<HTMLTableRowElement>) => {
    const target = rowHref?.(row);
    if (!target || (event.target as HTMLElement).closest("a, button, input, select, textarea, label, summary, details[open], [role=menu]")) {
      return;
    }
    if (window.getSelection()?.toString()) {
      return;
    }
    if (event.metaKey || event.ctrlKey) {
      window.open(target, "_blank", "noopener");
    } else {
      location.hash = target;
    }
  };
  return (
    <div className="table-wrap">
      <table className={cx("table", dense && "dense")}>
        {caption ? <caption className="sr-only">{caption}</caption> : null}
        <thead>
          <tr>
            {columns.map(column => (
              <th key={column.key} scope="col" className={cx(column.align === "right" && "num", column.optional && "optional", column.className)}>
                {column.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map(row => (
            <tr key={rowKey(row)} onClick={rowHref ? follow(row) : undefined} className={cx(rowHref?.(row) && "clickable", rowClass?.(row))}>
              {columns.map(column => (
                <td key={column.key} className={cx(column.align === "right" && "num", column.optional && "optional", column.className)}>
                  {column.cell(row)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** A count in a table: muted when zero, loud when it is bad. */
export function Count({ value, bad, warn }: { value: number | null | undefined; bad?: boolean; warn?: boolean }) {
  if (value === null || value === undefined) {
    return <span className="muted">—</span>;
  }
  return <span className={cx("count", value === 0 ? "zero" : bad ? "tone-text-bad" : warn ? "tone-text-warn" : null)}>{value.toLocaleString()}</span>;
}
