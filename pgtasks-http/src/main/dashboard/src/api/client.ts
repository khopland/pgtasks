import { ROUTES, type RouteName } from "./routes";
import type { Config } from "./types";

/** An answer the endpoint refused, with its status and what it said. */
export class ApiError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, message: string, body?: unknown) {
    super(message);
    this.status = status;
    this.body = body;
  }
}

let config: Config | null = null;

/** The page's configuration: where the endpoint is, and the CSRF token its changes send. */
export async function loadConfig(fresh = false): Promise<Config> {
  if (config && !fresh) {
    return config;
  }
  const response = await fetch("config.json", { cache: "no-store", credentials: "same-origin", headers: { Accept: "application/json" } });
  if (!response.ok) {
    throw new ApiError(response.status, `The dashboard's configuration couldn't be loaded (${response.status}).`);
  }
  config = (await response.json()) as Config;
  return config;
}

function csrfHeaders(): Record<string, string> {
  if (config?.csrf?.header && config.csrf.token) {
    return { [config.csrf.header]: config.csrf.token };
  }
  // Spring Security's CookieCsrfTokenRepository, when the page isn't behind its CSRF filter.
  const cookie = document.cookie.split("; ").find(entry => entry.startsWith("XSRF-TOKEN="));
  return cookie ? { "X-XSRF-TOKEN": decodeURIComponent(cookie.slice("XSRF-TOKEN=".length)) } : {};
}

export type Query = Record<string, string | number | null | undefined>;

export interface CallOptions {
  params?: Record<string, string | number>;
  query?: Query;
  body?: unknown;
}

function url(endpoint: string, name: RouteName, options: CallOptions): string {
  const [, template] = ROUTES[name];
  const path = template.replace(/\{(\w+)\}/g, (_, key: string) => {
    const value = options.params?.[key];
    if (value === undefined) {
      throw new Error(`Route ${name} needs ${key}`);
    }
    return encodeURIComponent(String(value));
  });
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(options.query ?? {})) {
    if (value !== null && value !== undefined && value !== "") {
      search.set(key, String(value));
    }
  }
  const text = search.toString();
  return endpoint + path + (text ? "?" + text : "");
}

/** Calls one of the ROUTES. Changes send the CSRF token, and retry once with a fresh one on 403. */
export async function api<T>(name: RouteName, options: CallOptions = {}, retried = false): Promise<T> {
  const { endpoint } = await loadConfig();
  if (!endpoint) {
    throw new ApiError(0, "The tasks endpoint isn't exposed.");
  }
  const [method] = ROUTES[name];
  const headers: Record<string, string> = { Accept: "application/json" };
  if (method !== "GET") {
    Object.assign(headers, csrfHeaders());
  }
  if (options.body !== undefined) {
    headers["Content-Type"] = "application/json";
  }
  const target = url(endpoint, name, options);
  const response = await fetch(target, {
    method,
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    cache: "no-store",
    credentials: endpoint.includes("://") ? "include" : "same-origin",
    redirect: "manual",
  });
  if (response.type === "opaqueredirect") {
    // Spring Security sends a browser without a session to its login page.
    throw new ApiError(401, describe(401, null));
  }
  if (response.status === 403 && method !== "GET" && !retried) {
    await loadConfig(true);
    return api<T>(name, options, true);
  }
  const text = await response.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = null;
    }
  }
  if (!response.ok) {
    throw new ApiError(response.status, describe(response.status, data), data);
  }
  return data as T;
}

function describe(status: number, data: unknown): string {
  const detail = data && typeof data === "object" && "error" in data && typeof data.error === "string" ? data.error : null;
  switch (status) {
    case 401:
      return "Sign in first: the tasks endpoint needs authentication.";
    case 403:
      return "Not allowed: the tasks endpoint refused this (a role, or a missing CSRF token).";
    case 404:
      return detail ?? "Not found.";
    case 409:
      return detail ?? "Someone else changed this first.";
    default:
      return detail ?? `The endpoint answered ${status}.`;
  }
}
