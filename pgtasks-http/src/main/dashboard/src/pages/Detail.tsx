import { href } from "../app/router";
import { useViewRow } from "../api/queries";
import { DetailActions, DetailTableCard, Fields } from "../components/Detail";
import { Card, Loading, Notice, PageHeader } from "../components/ui";
import { HIDDEN } from "../lib/format";

/** One row of any extension's view, in full: its fields, its tables and its actions. */
export function DetailPage({ view, rowKey }: { view: string; rowKey: string }) {
  const row = useViewRow(view, rowKey);
  const crumbs = [{ label: row.data?.view?.title ?? view, href: href("views", view) }];
  if (row.error && !row.data) {
    const gone = "status" in row.error && row.error.status === 404;
    return (
      <>
        <PageHeader crumbs={crumbs} title={rowKey} />
        <Notice tone={gone ? "info" : "bad"}>{gone ? `There is no ${rowKey} in this view now.` : row.error.message}</Notice>
      </>
    );
  }
  if (!row.data) {
    return <Loading />;
  }
  const detail = row.data;
  if (detail.error) {
    return (
      <>
        <PageHeader crumbs={crumbs} title={rowKey} />
        <Notice tone="warn">This view failed to open the row: <code className="mono">{detail.error}</code></Notice>
      </>
    );
  }
  const fields = detail.fields ?? [];
  const values = detail.values ?? {};
  const hidden = fields.some(field => field.payload && values[field.key] === HIDDEN);
  return (
    <>
      <PageHeader
        crumbs={crumbs}
        title={detail.title ?? rowKey}
        actions={<DetailActions detail={detail} what={rowKey} />}
        subtitle={detail.title && detail.title !== rowKey ? <code className="mono">{rowKey}</code> : null}
      />
      {hidden ? <Notice tone="info" icon="lock">Task data is hidden by <code className="mono">management.endpoint.tasks.show-values</code>.</Notice> : null}
      <Card title="Details">
        <Fields fields={fields} values={values} />
      </Card>
      {(detail.tables ?? []).map(table => <DetailTableCard key={table.name} table={table} />)}
    </>
  );
}
