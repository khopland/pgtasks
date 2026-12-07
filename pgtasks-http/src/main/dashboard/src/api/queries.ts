import { keepPreviousData, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useLive } from "../app/live";
import { api, type Query } from "./client";
import type { RouteName } from "./routes";
import type { DeadLetterPage, ExtensionView, FinishedPage, FlowPage, Overview, SearchPage, Task, TaskPage, Topic, ViewDetail } from "./types";

export const REFRESH_MS = 10_000;

/** Refetches on the live interval while live refresh is on and the tab is visible. */
function useInterval(enabled = true): number | false {
  const { live } = useLive();
  return live && enabled ? REFRESH_MS : false;
}

export function useOverview() {
  return useQuery({
    queryKey: ["overview"],
    queryFn: () => api<Overview>("overview"),
    refetchInterval: useInterval(),
  });
}

export function useTopic(name: string) {
  return useQuery({
    queryKey: ["topic", name],
    queryFn: () => api<Topic>("topic", { params: { topic: name } }),
    refetchInterval: useInterval(),
  });
}

export function useFinished(topic: string, query: Query, cursor: string | null) {
  return useQuery({
    queryKey: ["finished", topic, query, cursor],
    queryFn: () => api<FinishedPage>("finished", { params: { topic }, query: { ...query, cursor, limit: 50 } }),
    // Only the first page moves: later pages stay as they were read.
    refetchInterval: useInterval(cursor === null),
    placeholderData: keepPreviousData,
  });
}

export function useDeadLetters(topic: string, query: Query, after: number) {
  return useQuery({
    queryKey: ["deadLetters", topic, query, after],
    queryFn: () => api<DeadLetterPage>("deadLetters", { params: { topic }, query: { ...query, after: after || null, limit: 50 } }),
    refetchInterval: useInterval(after === 0),
    placeholderData: keepPreviousData,
  });
}

/**
 * Unfinished tasks. A search without an identifier or a reference can read the topic's whole
 * backlog, so it runs when asked for and after a change, never on the live interval.
 */
export function useUnfinished(topic: string, query: Query, after: number, enabled: boolean) {
  return useQuery({
    queryKey: ["tasks", topic, query, after],
    queryFn: () => api<TaskPage>("tasks", { params: { topic }, query: { ...query, after: after || null, limit: 50 } }),
    enabled,
    staleTime: Infinity,
    placeholderData: keepPreviousData,
  });
}

export function useTask(id: string) {
  return useQuery({
    queryKey: ["task", id],
    queryFn: () => api<Task>("task", { params: { id } }),
    refetchInterval: useInterval(),
    retry: (count, error) => !("status" in error && error.status === 404) && count < 2,
  });
}

export function useFlow(id: string) {
  return useQuery({
    queryKey: ["flow", id],
    queryFn: () => api<FlowPage>("flow", { params: { id }, query: { limit: 100 } }).catch(() => null),
    refetchInterval: useInterval(),
  });
}

export function useExtension(view: string, enabled = true) {
  return useQuery({
    queryKey: ["extension", view],
    queryFn: () => api<ExtensionView>("extension", { params: { view } }),
    refetchInterval: useInterval(),
    enabled,
  });
}

/** One row of a view in full, with its tables. */
export function useViewRow(view: string, key: string) {
  return useQuery({
    queryKey: ["extension", view, "row", key],
    queryFn: () => api<ViewDetail>("extensionRow", { params: { view }, query: { key } }),
    refetchInterval: useInterval(),
    retry: (count, error) => !("status" in error && error.status === 404) && count < 2,
  });
}

export function useSearch(by: "reference" | "identifier", text: string, before: number | null) {
  return useQuery({
    queryKey: ["search", by, text, before],
    queryFn: () => api<SearchPage>("search", { query: { [by]: text, before, limit: 25 } }),
    enabled: text.length > 0,
    placeholderData: keepPreviousData,
  });
}

/** A change through the endpoint; on success every query is read again, since anything may have moved. */
export function useAction<T, V = void>(name: RouteName, options: (variables: V) => { params?: Record<string, string | number>; body?: unknown }) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (variables: V) => api<T>(name, options(variables)),
    onSuccess: () => client.invalidateQueries(),
  });
}
