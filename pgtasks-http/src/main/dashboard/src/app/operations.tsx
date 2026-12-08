import { useQueryClient } from "@tanstack/react-query";
import { useCallback, useMemo, useState } from "react";
import { api } from "../api/client";
import type { Task, ViewAction } from "../api/types";
import { DialogForm, TypedConfirm, useConfirm, useDialog } from "../components/Dialogs";
import { useToast } from "../components/Toasts";
import { fromLocalInput, isJson, localInput, OUTCOMES, plural } from "../lib/format";
import { go } from "./router";

type Filter = Record<string, string>;

/**
 * Every change an operator can make, each asking first when it can't be undone, saying what it
 * did, and reading everything again after.
 */
export function useOperations() {
  const client = useQueryClient();
  const toast = useToast();
  const confirm = useConfirm();
  const open = useDialog();

  const refresh = useCallback(() => client.invalidateQueries(), [client]);

  /** Runs a call straight away, with a toast for either answer. */
  const now = useCallback(async <T,>(run: () => Promise<T>, said: (result: T) => string, failed = "It failed") => {
    try {
      const result = await run();
      toast(said(result));
      await refresh();
      return result;
    } catch (e) {
      toast(`${failed}: ${e instanceof Error ? e.message : String(e)}`, "bad");
      return null;
    }
  }, [toast, refresh]);

  const confirmed = useCallback(async <T,>(result: T | null, said: (result: T) => string, tone: "ok" | "bad" = "ok") => {
    if (result !== null) {
      toast(said(result), tone);
      await refresh();
    }
    return result;
  }, [toast, refresh]);

  return useMemo(() => ({
    revive: (topic: string, ids: number[]) => now(
      () => api<{ revived: number }>("revive", { params: { topic }, body: { ids: ids.join(",") } }),
      result => result.revived ? `Revived ${plural(result.revived, "dead letter")}.` : "Nothing to revive: no longer dead letters.",
      "Revive failed"),

    discard: async (topic: string, ids: number[]) => confirmed(await confirm({
      title: ids.length === 1 ? `Discard task #${ids[0]}` : `Discard ${plural(ids.length, "dead letter")}`,
      message: <>Give up on {ids.length === 1 ? "this dead letter" : "these dead letters"} of <strong>{topic}</strong>. They finish as failed; this can't be undone.</>,
      action: "Discard",
      danger: true,
      run: () => api<{ discarded: number }>("discard", { params: { topic }, body: { ids: ids.join(",") } }),
    }), result => `Discarded ${plural(result.discarded, "dead letter")}.`),

    reviveMatching: async (topic: string, filter: Filter | null) => confirmed(await confirm({
      title: filter ? "Revive matching dead letters" : "Revive every dead letter",
      message: <>Give every dead letter of <strong>{topic}</strong>{filter ? " that matches the filter" : ""} another round of attempts.</>,
      action: filter ? "Revive matching" : "Revive all",
      run: () => api<{ revived: number }>("revive", { params: { topic }, body: filter ?? { all: "true" } }),
    }), result => `Revived ${plural(result.revived, "dead letter")}.`),

    discardMatching: async (topic: string, filter: Filter | null) => confirmed(await confirm({
      title: filter ? "Discard matching dead letters" : "Discard every dead letter",
      message: <>Give up on every dead letter of <strong>{topic}</strong>{filter ? " that matches the filter" : ""}. They finish as failed; this can't be undone.</>,
      action: filter ? "Discard matching" : "Discard all",
      danger: true,
      typed: topic,
      run: () => api<{ discarded: number }>("discard", { params: { topic }, body: filter ?? { all: "true" } }),
    }), result => `Discarded ${plural(result.discarded, "dead letter")}.`),

    release: (topic: string, ids: number[]) => now(
      () => api<{ released: number }>("release", { params: { topic }, body: { ids: ids.join(",") } }),
      result => result.released ? `Released ${plural(result.released, "task")}: ready to run.` : "Nothing to release: no longer suspended.",
      "Release failed"),

    releaseAll: async (topic: string) => confirmed(await confirm({
      title: "Release every suspended task",
      message: <>Make every suspended task of <strong>{topic}</strong> ready, so it runs again with the attempts it has.</>,
      action: "Release all",
      run: () => api<{ released: number }>("release", { params: { topic }, body: { all: "true" } }),
    }), result => `Released ${plural(result.released, "suspended task")}.`),

    runNow: (topic: string, ids: number[]) => now(
      () => api<{ madeReady: number }>("runNow", { params: { topic }, body: { ids: ids.join(",") } }),
      result => result.madeReady ? `${plural(result.madeReady, "task")} ready to run now.` : "Nothing waited for a time any more.",
      "Run now failed"),

    cancel: async (topic: string, ids: number[], running = false) => {
      const one = ids.length === 1;
      const result = await confirm({
        title: running ? (one ? `Stop and cancel task #${ids[0]}` : `Stop and cancel ${plural(ids.length, "task")}`)
          : one ? `Cancel task #${ids[0]}` : `Cancel ${plural(ids.length, "task")}`,
        message: running
          ? <>Ask {one ? "it" : "them"} to stop. The node running {one ? "it" : "them"} in <strong>{topic}</strong> interrupts the handler, and the task finishes as cancelled once the handler returns, with nothing downstream; this can't be undone.</>
          : <>Take {one ? "it" : "them"} out of the queue of <strong>{topic}</strong>. A cancelled task finishes as cancelled and never runs; a running one is asked to stop. This can't be undone.</>,
        action: running ? "Stop and cancel" : "Cancel task",
        danger: true,
        run: () => api<{ cancelled: number; cancelling?: number }>("cancel", { params: { topic }, body: { ids: ids.join(",") } }),
      });
      return confirmed(result, value => {
        const stopping = value.cancelling ?? 0;
        if (!value.cancelled && !stopping) return "Not cancelled: it has finished.";
        return [value.cancelled ? `Cancelled ${plural(value.cancelled, "task")}.` : "", stopping ? `Asked ${plural(stopping, "running task")} to stop.` : ""].filter(Boolean).join(" ");
      }, result && !result.cancelled && !result.cancelling ? "bad" : "ok");
    },

    pause: async (topic: string) => confirmed(await confirm({
      title: `Pause ${topic}`,
      message: <>No node claims from <strong>{topic}</strong> until it is resumed. Pushes still go in and wait; batches already running finish.</>,
      action: "Pause topic",
      run: () => api<{ paused: boolean }>("pause", { params: { topic }, body: {} }),
    }), result => result.paused ? `Paused ${topic}.` : `${topic} was paused already.`),

    resume: (topic: string) => now(
      () => api<{ resumed: boolean }>("resume", { params: { topic }, body: {} }),
      result => result.resumed ? `Resumed ${topic}.` : `${topic} wasn't paused.`,
      "Resume failed"),

    purge: async (topic: string) => confirmed(await open<{ purged: number }>(close => <PurgeForm topic={topic} close={close} />),
      result => `Purged ${plural(result.purged, "finished task")}.`),

    deleteTopic: async (topic: string) => {
      const result = await confirm({
        title: `Delete ${topic}`,
        message: <>Deletes the topic with its history, on every node. It must have no unfinished tasks. A node whose code registers it creates it again when it starts, so remove it there first.</>,
        action: "Delete topic",
        danger: true,
        typed: topic,
        run: () => api<{ deletedTasks: number }>("deleteTopic", { params: { topic } }),
      });
      if (result) {
        toast(`Deleted ${topic} and ${plural(result.deletedTasks, "finished task")}.`);
        go();
        await refresh();
      }
    },

    replay: async (task: Task) => {
      const result = await confirm({
        title: `Replay task #${task.id}`,
        message: <>Push a new task to <strong>{task.topic}</strong> with the identifier, payload, headers, reference and group of #{task.id}. It runs as #{task.id}'s child in its flow{task.finished ? "" : ", beside the dead letter, which stays"}.</>,
        action: "Replay",
        run: () => api<{ replayed: number }>("replay", { params: { id: task.id }, body: {} }),
      });
      if (result) {
        toast(`Replayed task #${task.id} as #${result.replayed}.`);
        await refresh();
        go("tasks", result.replayed);
      }
    },

    editAndRevive: async (task: Task) => confirmed(await open<unknown>(close => <EditPayloadForm task={task} close={close} />),
      () => `Revived task #${task.id} with the edited payload.`),

    extensionAction: async (view: string, action: ViewAction, target: { key?: string; topic?: string }, what: string) => {
      const run = (params?: Record<string, string>) => api<unknown>("extensionAction", {
        params: { view, action: action.name },
        body: params ? { ...target, params } : target,
      });
      let result: unknown;
      if (action.parameters && action.parameters.length) {
        result = await open<unknown>(close => <ParametersForm action={action} what={what} run={run} close={close} />);
      } else if (action.confirm) {
        result = await confirm({ title: `${action.label}: ${what}`, message: action.confirm, action: action.label, run: () => run() });
      } else {
        result = await now(() => run(), () => `${action.label}: ${what}.`, `${action.label} failed`);
        return result;
      }
      return confirmed(result, () => `${action.label}: ${what}.`);
    },
  }), [now, confirmed, confirm, open, toast, refresh]);
}

function PurgeForm({ topic, close }: { topic: string; close: (result: { purged: number } | null) => void }) {
  const [outcome, setOutcome] = useState<string>("succeeded");
  const [before, setBefore] = useState(() => localInput(new Date(Date.now() - 30 * 86_400_000)));
  const [typed, setTyped] = useState("");
  return (
    <DialogForm
      title={`Purge ${topic}`}
      action="Purge"
      danger
      disabled={typed !== topic}
      close={close}
      onSubmit={() => {
        const at = fromLocalInput(before);
        if (!at) {
          throw new Error("Pick a time.");
        }
        return api<{ purged: number }>("purge", { params: { topic }, body: { outcome, before: at } });
      }}
    >
      <p className="dialog-message">Deletes finished tasks with this outcome that finished before the time, as retention does. This can't be undone.</p>
      <div className="field-row">
        <label className="field">
          <span>Outcome</span>
          <select value={outcome} onChange={event => setOutcome(event.target.value)}>
            {OUTCOMES.map(each => <option key={each} value={each}>{each}</option>)}
          </select>
        </label>
        <label className="field">
          <span>Finished before (your time)</span>
          <input type="datetime-local" value={before} onChange={event => setBefore(event.target.value)} />
        </label>
      </div>
      <TypedConfirm text={topic} value={typed} onChange={setTyped} />
    </DialogForm>
  );
}

/**
 * Edits a dead letter's payload and revives it, after its id is typed. The text is sent as typed,
 * never re-serialized (that would round large numbers); the server decodes it with the topic's
 * codec before anything changes, and its refusal shows here.
 */
function EditPayloadForm({ task, close }: { task: Task; close: (result: unknown) => void }) {
  const original = task.payload ?? "";
  const json = original !== "" && isJson(original);
  const [payload, setPayload] = useState(original);
  const [typed, setTyped] = useState("");
  return (
    <DialogForm
      title={`Edit and revive task #${task.id}`}
      action="Save and revive"
      danger
      wide
      disabled={typed !== String(task.id)}
      close={close}
      onSubmit={() => {
        if (json && !isJson(payload)) {
          throw new Error("This isn't JSON any more: fix it, or cancel.");
        }
        return api<unknown>("reviveWithPayload", { params: { id: task.id }, body: { payload } });
      }}
    >
      <p className="dialog-message">
        Replace the payload of dead letter #{task.id} of <strong>{task.topic}</strong> and give it a fresh round of attempts. The old payload isn't kept.
      </p>
      <label className="field">
        <span>Payload, as stored{task.payloadType ? ` (type ${task.payloadType})` : ""}</span>
        <textarea className="editor" rows={14} spellCheck={false} value={payload} onChange={event => setPayload(event.target.value)} />
      </label>
      <p className="muted small">{json ? "It must stay JSON. " : ""}The topic's codec on the server decodes it before anything is saved.</p>
      <TypedConfirm text={String(task.id)} value={typed} onChange={setTyped} />
    </DialogForm>
  );
}

function ParametersForm({ action, what, run, close }: {
  action: ViewAction;
  what: string;
  run: (params: Record<string, string>) => Promise<unknown>;
  close: (result: unknown) => void;
}) {
  const parameters = action.parameters ?? [];
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries(parameters.map(param => [param.name, param.defaultValue ?? ""])));
  return (
    <DialogForm
      title={`${action.label}: ${what}`}
      action={action.label}
      close={close}
      onSubmit={() => {
        const params: Record<string, string> = {};
        for (const param of parameters) {
          const value = (values[param.name] ?? "").trim();
          if (param.required && !value) {
            throw new Error(`${param.label} is required.`);
          }
          if (value) {
            params[param.name] = value;
          }
        }
        return run(params);
      }}
    >
      {action.confirm ? <p className="dialog-message">{action.confirm}</p> : null}
      {parameters.map(param => (
        <label className="field" key={param.name}>
          <span>
            {param.label}
            {param.required ? null : <span className="muted"> (optional)</span>}
          </span>
          {param.options.length ? (
            <select value={values[param.name] ?? ""} onChange={event => setValues({ ...values, [param.name]: event.target.value })}>
              {param.options.map(option => <option key={option} value={option}>{option === "" ? "(default)" : option}</option>)}
            </select>
          ) : (
            <input
              autoComplete="off"
              spellCheck={false}
              placeholder={param.placeholder ?? ""}
              value={values[param.name] ?? ""}
              onChange={event => setValues({ ...values, [param.name]: event.target.value })}
            />
          )}
        </label>
      ))}
    </DialogForm>
  );
}
