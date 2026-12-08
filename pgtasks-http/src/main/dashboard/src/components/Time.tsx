import { useLive } from "../app/live";
import { absolute, ageMs, duration, relative } from "../lib/format";

/** A time as "3 min ago" or "in 2 h", with the exact time on hover. */
export function When({ at, empty = "—" }: { at: string | null | undefined; empty?: string }) {
  const { now } = useLive();
  if (!at) {
    return <span className="muted">{empty}</span>;
  }
  return (
    <time dateTime={at} title={absolute(at)}>
      {relative(at, now)}
    </time>
  );
}

/** How long since a time: "4 min". */
export function Since({ at, empty = "—" }: { at: string | null | undefined; empty?: string }) {
  const { now } = useLive();
  const ms = ageMs(at, now);
  if (!at || ms === null) {
    return <span className="muted">{empty}</span>;
  }
  return (
    <time dateTime={at} title={"since " + absolute(at)}>
      {duration(Math.max(0, ms))}
    </time>
  );
}

/** When something is due next: "in 2 min", or "due" once the time has passed and it waits its turn. */
export function Due({ at, empty = "—" }: { at: string | null | undefined; empty?: string }) {
  const { now } = useLive();
  const ms = ageMs(at, now);
  if (!at || ms === null) {
    return <span className="muted">{empty}</span>;
  }
  if (ms > 1500) {
    return <time dateTime={at} title={`due since ${absolute(at)}`} className="tone-text-info">due</time>;
  }
  return <When at={at} empty={empty} />;
}
