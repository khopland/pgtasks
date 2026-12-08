import { useOverview } from "../api/queries";
import { Card, Loading, PageHeader } from "../components/ui";
import { SettingsTable } from "./Topic";

export function SettingsPage() {
  const { data } = useOverview();
  if (!data) {
    return <Loading />;
  }
  return (
    <>
      <PageHeader title="Settings" subtitle={<>Engine-wide settings of the installed extensions: the extension's default, the builder's value, or a <code className="mono">pgtasks.extensions.*</code> override. Each topic's own settings are on its page.</>} />
      <Card flush>
        <SettingsTable settings={data.settings} empty="No extension has engine-wide settings." />
      </Card>
    </>
  );
}
