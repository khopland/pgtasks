import { useState } from "react";
import { useLive } from "../app/live";
import { isInternal } from "../app/views";
import { useOverview } from "../api/queries";
import { Icon } from "../components/Icon";
import { TopicTable } from "../components/TopicTable";
import { Card, Loading, PageHeader } from "../components/ui";
import { plural } from "../lib/format";

export function TopicsPage() {
  const { data, isLoading } = useOverview();
  const { showInternal, setShowInternal } = useLive();
  const [filter, setFilter] = useState("");
  if (isLoading || !data) {
    return <Loading />;
  }
  const internal = data.topics.filter(isInternal);
  const text = filter.trim().toLowerCase();
  const topics = data.topics
    .filter(topic => showInternal || !isInternal(topic))
    .filter(topic => !text || topic.name.toLowerCase().includes(text) || (topic.module ?? "").toLowerCase().includes(text));
  const modules = new Set(topics.map(topic => topic.module ?? "(other nodes)"));
  return (
    <>
      <PageHeader
        title="Topics"
        subtitle={<>Every topic in the store, {plural(modules.size, "module")}. Topics an extension registered (feeds' reads, workflows' runs) are on their extension's page{internal.length ? "" : "."}{internal.length ? <>, and hidden here unless shown.</> : null}</>}
      />
      <Card
        flush
        title={
          <span className="filter-box">
            <Icon name="search" />
            <input
              type="search"
              placeholder="Filter by topic or module"
              aria-label="Filter topics"
              value={filter}
              onChange={event => setFilter(event.target.value)}
            />
          </span>
        }
        meta={<span className="muted">{plural(topics.length, "topic")}</span>}
        actions={internal.length ? (
          <label className="switch">
            <input type="checkbox" checked={showInternal} onChange={event => setShowInternal(event.target.checked)} />
            <span>Show {internal.length} internal</span>
          </label>
        ) : null}
      >
        <TopicTable topics={topics} sortable />
      </Card>
    </>
  );
}
