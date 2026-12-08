import { useLive } from "../app/live";
import { topicHref } from "../app/router";
import { useOverview } from "../api/queries";
import type { NodeRow } from "../api/types";
import { Icon } from "../components/Icon";
import { Table } from "../components/Table";
import { Since, When } from "../components/Time";
import { Badge, Card, Dot, Empty, Kv, Loading, Notice, PageHeader } from "../components/ui";
import { ageMs, duration, plural } from "../lib/format";

export function NodesPage() {
  const { data } = useOverview();
  const { now } = useLive();
  if (!data) {
    return <Loading />;
  }
  const self = data.node;
  const term = (self?.leaseTermSeconds ?? 60) * 1000;
  return (
    <>
      <PageHeader title="Nodes" subtitle={<>Every node that runs the engine on this database. A node whose heartbeat is older than {duration(term)} has stopped or lost the database; its claims go to the others.</>} />
      {self ? (
        <Card title={<>This node: {self.name} <span className="muted">#{self.id}</span></>} icon="server" meta={
          <span className="badges">
            <Badge tone={self.running ? "ok" : "bad"}>{self.running ? "running" : "stopped"}</Badge>
            {self.leader ? <Badge tone="info">housekeeping leader</Badge> : null}
          </span>
        }>
          <Kv items={[
            ["Processes", self.processing.length ? <span className="link-list">{self.processing.map(topic => <a key={topic} href={topicHref(topic)}>{topic}</a>)}</span> : "no topics"],
            ["Held back", self.held.length ? (
              <ul className="plain-list">
                {self.held.map(held => (
                  <li key={held.topic + held.gate}>
                    <a href={topicHref(held.topic)}>{held.topic}</a> by <strong>{held.gate}</strong>{held.reason ? ` (${held.reason})` : ""} for <Since at={held.since} />, until <When at={held.until} />
                  </li>
                ))}
              </ul>
            ) : "nothing"],
            ["Jobs", self.failingJobs.length ? (
              <ul className="plain-list">
                {self.failingJobs.map(job => (
                  <li key={job.name} className="tone-text-warn">
                    <Icon name="alert" size={13} /> <strong>{job.name}</strong> failed {plural(job.failuresInARow, "run")} in a row, last <When at={job.lastFailure} />
                    {job.lastError ? <>: <code className="mono">{job.lastError}</code></> : null}
                  </li>
                ))}
              </ul>
            ) : "every job's last run worked"],
          ]} />
        </Card>
      ) : <Notice tone="warn">This node isn't registered.</Notice>}
      <Card title="Every node" icon="server" meta={<span className="muted">{plural(data.nodes.length, "node")}</span>} flush>
        <Table<NodeRow>
          columns={[
            {
              key: "name",
              header: "Node",
              cell: node => {
                const late = (ageMs(node.heartbeatAt, now) ?? 0) > term;
                return (
                  <span className="topic-cell">
                    <Dot tone={late ? "warn" : "ok"} title={late ? "heartbeat late" : "beating"} />
                    <span>{node.name} <span className="muted">#{node.id}</span>{self && node.id === self.id ? <span className="muted small"> (this node)</span> : null}</span>
                  </span>
                );
              },
            },
            { key: "version", header: "Version", optional: true, cell: node => node.version ?? <span className="muted">—</span> },
            {
              key: "heartbeat",
              header: "Heartbeat",
              cell: node => (
                <span>
                  <When at={node.heartbeatAt} />
                  {(ageMs(node.heartbeatAt, now) ?? 0) > term ? <> <Badge tone="warn">late</Badge></> : null}
                </span>
              ),
            },
            { key: "started", header: "Up for", optional: true, cell: node => <Since at={node.startedAt} /> },
            { key: "leases", header: "Leads", cell: node => node.leases.length ? <span className="badges">{node.leases.map(lease => <Badge key={lease} tone="info" dot={false}>{lease}</Badge>)}</span> : <span className="muted">—</span> },
          ]}
          rows={data.nodes}
          rowKey={node => node.id}
          empty={<Empty icon="server" title="No nodes registered." />}
        />
      </Card>
    </>
  );
}
