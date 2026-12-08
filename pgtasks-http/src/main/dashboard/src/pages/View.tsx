import { useExtension } from "../api/queries";
import { ViewTable } from "../components/ViewTable";
import { Card, Loading, Notice, PageHeader } from "../components/ui";

/** Any extension's view, as a table. */
export function ViewPage({ name }: { name: string }) {
  const view = useExtension(name);
  if (view.error && !view.data) {
    return <Notice tone={"status" in view.error && view.error.status === 404 ? "info" : "bad"}>{"status" in view.error && view.error.status === 404 ? `No view ${name} on this node.` : view.error.message}</Notice>;
  }
  if (!view.data) {
    return <Loading />;
  }
  return (
    <>
      <PageHeader title={view.data.title} subtitle={view.data.note} />
      <Card flush>
        <ViewTable view={view.data} />
      </Card>
    </>
  );
}
