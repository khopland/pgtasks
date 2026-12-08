import type { TaskProgress } from "../api/types";
import { When } from "./Time";

/** How far a running task's handler says it has got: a bar, the share done if it said, and its message. */
export function ProgressBar({ progress, compact }: { progress: TaskProgress; compact?: boolean }) {
  const percent = progress.fraction === null ? null : Math.round(progress.fraction * 100);
  const label = percent === null ? (progress.message ?? "Working") : `${percent}%${progress.message ? `, ${progress.message}` : ""}`;
  return (
    <span className={compact ? "task-progress compact" : "task-progress"}>
      {percent === null ? <progress aria-label={label} /> : <progress value={progress.fraction ?? 0} max={1} aria-label={label} />}
      <span className="task-progress-text">
        {percent === null ? null : <strong>{percent}%</strong>}
        {progress.message ? <span className={compact ? "muted" : undefined}>{progress.message}</span> : null}
        {compact ? null : <span className="muted small">reported <When at={progress.reportedAt} /></span>}
      </span>
    </span>
  );
}
