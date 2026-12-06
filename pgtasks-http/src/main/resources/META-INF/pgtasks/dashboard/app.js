/*
 * pgtasks dashboard: a page over the tasks Actuator endpoint, with no build step and no
 * dependencies. Every text from the server goes into the page as text (textContent or text
 * nodes), never as HTML. Values the endpoint hides (show-values) stay hidden: the page only shows
 * what the endpoint returns.
 */
"use strict";

// Every call the page makes to the endpoint. Tests read this table: keep one route per line.
// routes:begin
const ROUTES = {
  overview: ["GET", ""],
  topic: ["GET", "/topics/{topic}"],
  deadLetters: ["GET", "/topics/{topic}/dead-letters"],
  revive: ["POST", "/topics/{topic}/revive"],
  discard: ["POST", "/topics/{topic}/discard"],
  tasks: ["GET", "/topics/{topic}/tasks"],
  finished: ["GET", "/topics/{topic}/finished"],
  release: ["POST", "/topics/{topic}/release"],
  runNow: ["POST", "/topics/{topic}/run-now"],
  cancel: ["POST", "/topics/{topic}/cancel"],
  purge: ["POST", "/topics/{topic}/purge"],
  deleteTopic: ["DELETE", "/topics/{topic}"],
  pause: ["POST", "/topics/{topic}/pause"],
  resume: ["POST", "/topics/{topic}/resume"],
  search: ["GET", "/tasks"],
  task: ["GET", "/tasks/{id}"],
  flow: ["GET", "/tasks/{id}/flow"],
  reviveWithPayload: ["POST", "/tasks/{id}/revive-with-payload"],
  replay: ["POST", "/tasks/{id}/replay"],
  extension: ["GET", "/extensions/{view}"],
  extensionAction: ["POST", "/extensions/{view}/{action}"],
};
// routes:end

const HIDDEN = "******";
const REFRESH_MS = 10000;
const OUTCOMES = ["succeeded", "filtered", "failed", "redundant", "cancelled", "expired"];
const STATES = ["scheduled", "retrying", "ready", "active", "suspended", "dead_letter"];
/** States shown as bad: a dead letter, and a task that finished as failed. */
const BAD = new Set(["dead_letter", "failed"]);
/** States that wait for a time, which "Run now" ends: delayed and backing off. */
const WAITING = new Set(["scheduled", "retrying"]);

const state = {
  config: null,
  canMutate: null,
  deadLetters: {}, // per topic: { cursors: [0], selected: Set, filter: null | { identifier, error, failedFrom, failedUntil } }
  // per topic: { filter: null (no search yet) or the search's fields, cursors: [0], page, stale }. A search can
  // read a topic's whole backlog, so it runs when asked for, on a page change and after a change, not on every refresh.
  searches: {},
  // per topic: { filter: null or search fields + order, cursors: [null], page, stale } for finished-task history.
  finished: {},
  // The overview's search of every topic: what is typed, and the search run (null before one) with its pages.
  everywhere: { by: "reference", text: "", query: null, cursors: [null] },
  timer: null,
  seq: 0, // the latest render wins
};

function editable() {
  return state.canMutate !== false;
}

// ---------------------------------------------------------------------------------------------
// DOM helpers: text only.

function h(tag, props, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(props || {})) {
    if (value === null || value === undefined || value === false) {
      continue;
    }
    if (key === "class") {
      el.className = value;
    } else if (key.startsWith("on") && typeof value === "function") {
      el.addEventListener(key.slice(2), value);
    } else if (key === "checked" || key === "disabled" || key === "value" || key === "selected" || key === "required") {
      el[key] = value;
    } else if (key === "href") {
      el.setAttribute("href", safeHref(value));
    } else {
      el.setAttribute(key, value === true ? "" : String(value));
    }
  }
  add(el, children);
  return el;
}

function add(el, children) {
  for (const child of children.flat(Infinity)) {
    if (child === null || child === undefined || child === false) {
      continue;
    }
    el.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return el;
}

/** Links are in-page routes only. */
function safeHref(value) {
  return typeof value === "string" && value.startsWith("#/") ? value : "#/";
}

function link(route, ...text) {
  return h("a", { href: route }, ...text);
}

function topicLink(name) {
  return link("#/topics/" + encodeURIComponent(name), name);
}

function taskLink(id) {
  return id === null || id === undefined ? "—" : link("#/tasks/" + encodeURIComponent(id), "#" + id);
}

function chip(text, kind, title) {
  return h("span", { class: "chip" + (kind ? " " + kind : ""), title }, text);
}

function panel(title, options, ...body) {
  const head = h("div", { class: "panel-head" }, h("h2", null, title), options && options.meta, options && options.actions
    ? h("div", { class: "actions" }, options.actions) : null);
  return h("section", { class: "panel" }, head, body, options && options.note ? h("div", { class: "panel-note" }, options.note) : null);
}

function table(columns, rows, empty) {
  if (!rows.length) {
    return h("div", { class: "empty" }, empty || "Nothing here.");
  }
  return h("div", { class: "table-wrap" }, h("table", null,
    h("thead", null, h("tr", null, columns.map(column => h("th", { class: column.num ? "num" : null, scope: "col" }, column.label)))),
    h("tbody", null, rows.map(row => h("tr", null, columns.map(column => {
      const value = column.value(row);
      if (value instanceof Node && value.nodeName === "TD") {
        return value;
      }
      return h("td", { class: column.num ? "num" : column.class || null }, value === null || value === undefined ? "—" : value);
    }))))));
}

function count(value, hot) {
  if (value === null || value === undefined) {
    return h("td", { class: "num zero" }, "—");
  }
  return h("td", { class: "num" + (value === 0 ? " zero" : hot ? " hot" : "") }, number(value));
}

function number(value) {
  return typeof value === "number" ? value.toLocaleString() : String(value);
}

/** A value the endpoint may hide: shown as a marker, never as the asterisks. */
function value(text) {
  if (text === HIDDEN) {
    return h("span", { class: "hidden-value", title: "Hidden by management.endpoint.tasks.show-values" }, "hidden");
  }
  return text === null || text === undefined ? "—" : text;
}

// ---------------------------------------------------------------------------------------------
// Time

function duration(ms) {
  const s = Math.round(Math.abs(ms) / 1000);
  if (s < 60) return s + " s";
  const m = Math.round(s / 60);
  if (m < 60) return m + " min";
  const hours = Math.round(m / 6) / 10;
  if (hours < 48) return hours + " h";
  return Math.round(hours / 2.4) / 10 + " d";
}

function age(iso) {
  return iso ? Date.now() - Date.parse(iso) : null;
}

function time(iso) {
  if (!iso) {
    return "—";
  }
  const ms = age(iso);
  const text = Math.abs(ms) < 1000 ? "now" : ms > 0 ? duration(ms) + " ago" : "in " + duration(ms);
  return h("time", { datetime: iso, title: new Date(iso).toLocaleString() }, text);
}

function since(iso) {
  return iso ? h("time", { datetime: iso, title: "since " + new Date(iso).toLocaleString() }, duration(age(iso))) : "—";
}

// ---------------------------------------------------------------------------------------------
// The endpoint

class ApiError extends Error {
  constructor(status, message, body) {
    super(message);
    this.status = status;
    this.body = body;
  }
}

async function loadConfig() {
  const response = await fetch("config.json", { cache: "no-store", credentials: "same-origin", headers: { Accept: "application/json" } });
  if (!response.ok) {
    throw new ApiError(response.status, "The dashboard's configuration couldn't be loaded (" + response.status + ")");
  }
  state.config = await response.json();
}

function csrfHeaders() {
  const config = state.config || {};
  if (config.csrf && config.csrf.header && config.csrf.token) {
    return { [config.csrf.header]: config.csrf.token };
  }
  // Spring Security's CookieCsrfTokenRepository, when the page isn't behind its CSRF filter.
  const cookie = document.cookie.split("; ").find(entry => entry.startsWith("XSRF-TOKEN="));
  return cookie ? { "X-XSRF-TOKEN": decodeURIComponent(cookie.slice("XSRF-TOKEN=".length)) } : {};
}

function url(name, params, query) {
  const [, template] = ROUTES[name];
  const path = template.replace(/\{(\w+)\}/g, (_, key) => encodeURIComponent(String(params[key])));
  const search = new URLSearchParams();
  for (const [key, val] of Object.entries(query || {})) {
    if (val !== null && val !== undefined && val !== "") {
      search.set(key, String(val));
    }
  }
  const text = search.toString();
  return state.config.endpoint + path + (text ? "?" + text : "");
}

/** Calls one of the ROUTES. Writes send the CSRF token, and retry once with a fresh one on 403. */
async function api(name, params, options) {
  if (!state.config || !state.config.endpoint) {
    throw new ApiError(0, "The tasks endpoint isn't exposed");
  }
  const [method] = ROUTES[name];
  const body = options && options.body;
  if (method !== "GET") {
    Object.values(state.searches).forEach(search => {
      search.stale = true;
    });
    Object.values(state.finished).forEach(search => {
      search.stale = true;
    });
  }
  const target = url(name, params || {}, options && options.query);
  const headers = { Accept: "application/json" };
  if (method !== "GET") {
    Object.assign(headers, csrfHeaders());
  }
  if (body !== undefined) {
    headers["Content-Type"] = "application/json";
  }
  const response = await fetch(target, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    cache: "no-store",
    credentials: state.config.endpoint.includes("://") ? "include" : "same-origin",
    redirect: "manual",
  });
  if (response.type === "opaqueredirect") {
    // Spring Security sends a browser without a session to its login page.
    throw new ApiError(401, describe(401, null));
  }
  if (response.status === 403 && method !== "GET" && !(options && options.retried)) {
    await loadConfig();
    return api(name, params, Object.assign({}, options, { retried: true }));
  }
  let data = null;
  const text = await response.text();
  if (text) {
    try {
      data = JSON.parse(text);
    } catch (e) {
      data = null;
    }
  }
  if (!response.ok) {
    throw new ApiError(response.status, describe(response.status, data), data);
  }
  return data;
}

function describe(status, data) {
  const detail = data && typeof data.error === "string" ? data.error : null;
  switch (status) {
    case 401: return "Sign in first: the tasks endpoint needs authentication.";
    case 403: return "Not allowed: the tasks endpoint refused this (a role, or a missing CSRF token).";
    case 404: return detail || "Not found.";
    case 409: return detail || "Someone else changed this first.";
    default: return detail || "The endpoint answered " + status + ".";
  }
}

// ---------------------------------------------------------------------------------------------
// Feedback

function toast(message, bad) {
  const el = h("div", { class: "toast" + (bad ? " bad" : "") }, message);
  document.getElementById("toasts").append(el);
  setTimeout(() => el.remove(), bad ? 8000 : 4000);
}

function failure(error) {
  return h("div", { class: "notice bad" }, error && error.message ? error.message : String(error));
}

/** A dialog with a form; resolves with what submit returns, or null when cancelled. */
function dialog(build) {
  const el = document.getElementById("dialog");
  return new Promise(resolve => {
    const error = h("div", { class: "error", hidden: true });
    let done = false;
    const close = result => {
      if (!done) {
        done = true;
        el.onclose = null;
        el.close();
        resolve(result);
      }
    };
    const content = build({
      error,
      cancel: () => close(null),
      fail: message => {
        error.textContent = message;
        error.hidden = false;
      },
      close,
    });
    const form = h("form", { method: "dialog", novalidate: true }, content.body, error,
      h("div", { class: "buttons" },
        h("button", { type: "button", class: "ghost", onclick: () => close(null) }, "Cancel"),
        content.submit));
    form.addEventListener("submit", async event => {
      event.preventDefault();
      if (content.valid && !content.valid()) {
        return;
      }
      content.submit.disabled = true;
      try {
        const result = await content.onsubmit();
        if (result !== undefined) {
          close(result);
        }
      } catch (e) {
        error.textContent = e.message || String(e);
        error.hidden = false;
      } finally {
        content.submit.disabled = false;
      }
    });
    el.replaceChildren(form);
    el.classList.toggle("wide", Boolean(content.wide));
    el.onclose = () => close(null);
    el.showModal();
    const first = form.querySelector("input, select, textarea");
    (first || content.submit).focus();
  });
}

/**
 * Asks before an action. With typed, the button stays disabled until that text is typed: for
 * what can't be undone.
 */
function ask({ title, message, action, danger, typed, run }) {
  return dialog(({ fail }) => {
    const submit = h("button", { type: "submit", class: danger ? "danger solid" : "primary", disabled: Boolean(typed) }, action);
    const body = [h("h2", null, title), add(h("p", null), [message].flat())];
    if (typed) {
      const input = h("input", { autocomplete: "off", spellcheck: "false", "aria-label": "Type " + typed + " to confirm" });
      input.addEventListener("input", () => {
        submit.disabled = input.value !== typed;
      });
      body.push(h("label", { class: "field" }, h("span", null, "Type ", h("code", null, typed), " to confirm"), input));
    }
    return {
      body,
      submit,
      onsubmit: async () => {
        try {
          return await run();
        } catch (e) {
          fail(e.message);
          return undefined;
        }
      },
    };
  });
}

// ---------------------------------------------------------------------------------------------
// Views

const main = () => document.getElementById("main");

async function render(options) {
  const seq = ++state.seq;
  const quiet = options && options.quiet;
  try {
    if (!state.config) {
      await loadConfig();
    }
    if (!state.config.endpoint) {
      main().replaceChildren(h("div", { class: "notice warn" },
        "The tasks endpoint isn't exposed, so there is nothing to show. Add it with ",
        h("code", null, "management.endpoints.web.exposure.include=health,tasks"), "."));
      return;
    }
    const route = location.hash.replace(/^#\/?/, "").split("/").map(part => decodeURIComponent(part));
    let view;
    if (route[0] === "topics" && route[1]) {
      view = await topicView(route[1]);
    } else if (route[0] === "tasks" && route[1]) {
      view = await taskView(route[1]);
    } else {
      view = await overviewView();
    }
    if (seq !== state.seq) {
      return;
    }
    const scroll = window.scrollY;
    main().replaceChildren(add(document.createDocumentFragment(), [view]));
    if (quiet) {
      window.scrollTo(0, scroll);
    } else {
      window.scrollTo(0, 0);
    }
  } catch (e) {
    if (seq !== state.seq) {
      return;
    }
    if (!quiet) {
      main().replaceChildren(failure(e));
    } else {
      toast(e.message || String(e), true);
    }
  }
}

function refresh() {
  return render({ quiet: true });
}

// --- Overview

async function overviewView() {
  const data = await api("overview");
  state.canMutate = data.canMutate !== false;
  showNode(data.node);
  const topics = data.topics || [];
  const total = key => topics.reduce((sum, topic) => sum + (topic.queue ? topic.queue[key] || 0 : 0), 0);
  const oldest = topics.map(topic => topic.queue && topic.queue.oldestReadyAt).filter(Boolean).sort()[0];
  const stats = h("div", { class: "stats" },
    stat("Topics", topics.length),
    stat("Ready", total("ready")),
    stat("Active", total("active")),
    stat("Oldest ready", oldest ? since(oldest) : "—"),
    stat("Failing", total("failing"), total("failing") ? "warn" : null),
    stat("Dead letters", total("deadLetters"), total("deadLetters") ? "bad" : null));

  const byName = new Map(topics.map(topic => [topic.name, topic]));
  const modules = Object.entries(data.modules || {});
  const counted = topics.map(topic => topic.queue && topic.queue.countedAt).filter(Boolean).sort()[0];
  const stale = counted && age(counted) > 3 * 60 * 1000;
  const topicPanels = modules.length ? modules.map(([module, names]) => panel(module, {
    meta: h("span", { class: "muted" }, names.length + (names.length === 1 ? " topic" : " topics")),
  }, topicTable(names.map(name => byName.get(name)).filter(Boolean)))) : [h("div", { class: "notice" }, "No topics yet.")];

  // Each table's rows come with their own request, so a view that fails leaves the rest of the page as it is.
  const tables = await Promise.all((data.extensions || []).filter(view => view.error || (view.columns && view.columns.length))
    .map(view => view.error ? view : api("extension", { view: view.name }).catch(e => ({ name: view.name, title: view.title, error: e.message }))));
  const found = await searchEverywhere();
  return [
    stats,
    everywherePanel(found),
    stale ? h("div", { class: "notice warn" }, "The counts are ", since(counted),
      " old: is any node running housekeeping? (", h("code", null, "pgtasks.queue.snapshot.age"), ")") : null,
    nodeNotices(data.node),
    topicPanels,
    tables.map(view => extensionPanel(view)),
    data.settings ? extensionSettingsPanel(data.settings) : null,
    nodesPanel(data.node, data.nodes || []),
    counted ? h("p", { class: "muted" }, "Counts as of ", time(counted), ", from the housekeeping leader's snapshot.") : null,
  ];
}

// --- Search of every topic, by reference or identifier

const SEARCH_PAGE = 25;

/** The page of the search the overview shows, or null before a search; a failed search shows its error in the panel. */
async function searchEverywhere() {
  const search = state.everywhere;
  if (!search.query) {
    return null;
  }
  const before = search.cursors[search.cursors.length - 1];
  return api("search", {}, { query: { [search.query.by]: search.query.text, before, limit: SEARCH_PAGE } })
    .catch(e => ({ error: e.message }));
}

function everywherePanel(found) {
  const search = state.everywhere;
  const by = h("select", { name: "by", "aria-label": "Search by", onchange: event => {
    search.by = event.target.value;
  } },
  h("option", { value: "reference", selected: search.by === "reference" }, "Reference"),
  h("option", { value: "identifier", selected: search.by === "identifier" }, "Identifier"));
  const text = h("input", { type: "search", name: "text", value: search.text, autocomplete: "off", spellcheck: "false",
    placeholder: search.by === "identifier" ? "order-7" : "a correlation id", "aria-label": "Reference or identifier",
    oninput: event => {
      search.text = event.target.value;
    } });
  const form = h("form", { class: "find-all", role: "search", onsubmit: event => {
    event.preventDefault();
    const value = text.value.trim();
    if (!value) {
      toast("Type a reference or an identifier.", true);
      return;
    }
    search.query = { by: by.value, text: value };
    search.cursors = [null];
    refresh();
  } }, by, text, h("button", { type: "submit", class: "primary" }, "Search"),
  search.query ? h("button", { type: "button", class: "ghost", onclick: () => {
    search.query = null;
    search.text = "";
    refresh();
  } }, "Clear") : null);
  if (!found) {
    return panel("Find tasks in every topic", {
      note: "Queued, finished and archived tasks of every topic with this reference or identifier, newest first.",
    }, h("div", { class: "panel-body" }, form));
  }
  if (found.error) {
    return panel("Find tasks in every topic", null, h("div", { class: "panel-body" }, form), failure(found.error));
  }
  const go = cursors => {
    search.cursors = cursors;
    refresh();
  };
  const rows = table([
    { label: "Task", value: task => taskLink(task.id) },
    { label: "Topic", value: task => h("td", { class: "wrap" }, topicLink(task.topic)) },
    { label: "Identifier", value: task => h("td", { class: "wrap mono" }, task.identifier) },
    { label: "State", value: task => chip(task.state, BAD.has(task.state) ? "bad" : task.finished ? "ok" : task.state === "retrying" ? "warn" : "info") },
    { label: "Reference", value: task => h("td", { class: "wrap mono" }, task.reference || "—") },
    { label: "Created", value: task => time(task.createdAt) },
    { label: "Completed", value: task => time(task.completedAt) },
  ], found.tasks || [], search.cursors.length > 1 ? "No more tasks." : "No task in any topic has this " + search.query.by + ".");
  const pager = h("div", { class: "pager" },
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go([null]) }, "Newest"),
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go(search.cursors.slice(0, -1)) }, "Newer"),
    h("button", { type: "button", class: "small", disabled: found.next === null || found.next === undefined,
      onclick: () => go(search.cursors.concat([found.next])) }, "Older"),
    h("span", { class: "muted" }, "Page " + search.cursors.length + ", newest first"));
  return panel("Find tasks in every topic", {
    meta: chip(search.query.by + ": " + search.query.text, "info"),
  }, h("div", { class: "panel-body" }, form), rows, pager);
}

/** Topics this node's claim gates hold back, and jobs whose last run failed: neither changes the health, but both are worth seeing. */
function nodeNotices(node) {
  if (!node) {
    return null;
  }
  const held = node.held || [];
  const failing = node.failingJobs || [];
  return [
    held.length ? h("div", { class: "notice" }, "Held back on this node: ",
      held.map((each, index) => [index ? ", " : null, topicLink(each.topic), " by ", h("strong", null, each.gate),
        each.reason ? " (" + each.reason + ")" : null, " for ", since(each.since)]),
      ". Its tasks wait; nothing is lost.") : null,
    failing.map(job => h("div", { class: "notice warn" }, "The ", h("strong", null, job.name), " job failed ",
      job.failuresInARow === 1 ? "its last run" : "its last " + job.failuresInARow + " runs", ", last ", time(job.lastFailure),
      job.lastError ? [": ", h("code", null, job.lastError)] : null, ". It runs again on its own.")),
  ];
}

/** An extension's view: a table of its rows, with a button for each action a row offers; or what failed. */
function extensionPanel(view) {
  if (view.error) {
    return panel(view.title || view.name, {}, h("div", { class: "notice warn" }, "This view failed: ", h("code", null, view.error)));
  }
  const actions = new Map((view.actions || []).map(action => [action.name, action]));
  const columns = view.columns.map(column => ({
    label: column.label,
    value: row => cell(column.kind, row.values[column.key]),
  }));
  if (actions.size && editable()) {
    columns.push({ label: h("span", { class: "sr-only" }, "Actions"), value: row => h("td", { class: "nowrap" },
      (row.actions || []).filter(name => actions.has(name)).map(name => h("button", { type: "button", class: "small",
        onclick: () => extensionAction(view.name, actions.get(name), { key: row.key }, row.key) }, actions.get(name).label))) });
  }
  const rows = view.rows || [];
  return panel(view.title, {
    meta: h("span", { class: "muted" }, rows.length + (rows.length === 1 ? " row" : " rows")),
    note: view.note,
  }, table(columns, rows, "Nothing here."));
}

/** A value of an extension's row, drawn as its column says. */
function cell(kind, val) {
  if (val === null || val === undefined) {
    return "—";
  }
  switch (kind) {
    case "time": return time(val);
    case "topic": return h("td", { class: "wrap" }, topicLink(String(val)));
    case "code": return h("td", { class: "wrap mono" }, String(val));
    case "flag": return val ? chip("yes", "ok") : chip("no");
    default: return h("td", { class: "wrap" }, String(val));
  }
}

/** Runs an extension's action on a row or a topic: with a parameter form, confirmation dialog, or immediately. */
async function extensionAction(view, action, target, what) {
  let result;
  if (action.parameters && action.parameters.length) {
    result = await dialog(({ fail }) => {
      const inputs = action.parameters.map(param => {
        let control;
        if (param.options && param.options.length) {
          control = h("select", { name: param.name, required: Boolean(param.required) },
            param.options.map(opt => h("option", { value: opt, selected: param.defaultValue === opt }, opt === "" ? "(default)" : opt)));
        } else {
          control = h("input", {
            name: param.name,
            autocomplete: "off",
            spellcheck: "false",
            required: Boolean(param.required),
            placeholder: param.placeholder || "",
            value: param.defaultValue || "",
          });
        }
        return { param, control };
      });
      const submit = h("button", { type: "submit", class: "primary" }, action.label);
      return {
        body: [
          h("h2", null, action.label + " " + what),
          action.confirm ? h("p", { class: "muted" }, action.confirm) : null,
          ...inputs.map(({ param, control }) => h("label", { class: "field" }, h("span", null, param.label), control)),
        ],
        submit,
        valid: () => {
          for (const { param, control } of inputs) {
            if (param.required && !control.value.trim()) {
              fail(param.label + " is required.");
              return false;
            }
          }
          return true;
        },
        onsubmit: async () => {
          const params = {};
          for (const { param, control } of inputs) {
            if (control.value.trim() !== "") {
              params[param.name] = control.value.trim();
            }
          }
          try {
            return await api("extensionAction", { view: view, action: action.name }, { body: Object.assign({}, target, { params }) });
          } catch (e) {
            fail(e.message);
            return undefined;
          }
        },
      };
    });
  } else {
    const run = () => api("extensionAction", { view: view, action: action.name }, { body: target });
    if (action.confirm) {
      result = await ask({ title: action.label + " " + what, message: action.confirm, action: action.label, run });
    } else {
      try {
        result = await run();
      } catch (e) {
        toast(action.label + " failed: " + e.message, "bad");
        return;
      }
    }
  }
  if (result) {
    toast(action.label + ": " + what + ".");
    setTimeout(refresh, 500);
  }
}

/** The extensions' engine-wide settings, with where each value came from. */
function extensionSettingsPanel(settings) {
  const rows = Object.entries(settings).map(([key, setting]) => ({ key, value: setting.value, source: setting.source }));
  return panel("Extension settings", {
    note: "Engine-wide settings of the installed extensions: the extension's default, the builder's value, or a pgtasks.extensions.* override.",
  }, table([
    { label: "Setting", value: row => h("td", { class: "mono" }, row.key) },
    { label: "Value", value: row => h("td", { class: "wrap mono" }, row.value) },
    { label: "From", value: row => chip(...(SOURCES[row.source] || [row.source, null])) },
  ], rows, "No settings."));
}

function stat(label, val, kind) {
  return h("div", { class: "stat" + (kind ? " " + kind : "") }, h("div", { class: "label" }, label),
    h("div", { class: "value" }, typeof val === "number" ? number(val) : val));
}

function topicStatus(topic) {
  const extensions = Object.entries(topic.extensions || {}).filter(([, said]) => said.status);
  return h("span", { class: "chips" },
    topic.pausedAt ? chip("paused", "warn", "Paused on every node since " + new Date(topic.pausedAt).toLocaleString()) : null,
    topic.processing ? chip("running", "ok", "This node processes it") : chip("not here", null, "This node doesn't process it"),
    extensions.map(([view, said]) => chip(said.status, "warn", "From the " + view + " extension")));
}

/** Pauses a topic on every node, after the operator confirms. */
async function pauseTopic(topic) {
  const result = await ask({
    title: "Pause " + topic,
    message: ["No node claims from ", h("strong", null, topic), " until it is resumed. Pushes still go in and wait; batches already running finish."],
    action: "Pause",
    run: () => api("pause", { topic }, { body: {} }),
  });
  if (result) {
    toast(result.paused ? "Paused " + topic + "." : topic + " was paused already.");
    setTimeout(refresh, 300);
  }
}

/** Resumes a paused topic at once: every node claims from it again. */
async function resumeTopic(topic) {
  try {
    const result = await api("resume", { topic }, { body: {} });
    toast(result.resumed ? "Resumed " + topic + "." : topic + " wasn't paused.");
    setTimeout(refresh, 300);
  } catch (e) {
    toast("Resume failed: " + e.message, "bad");
  }
}

/** Buttons for the actions the extensions offer on a topic, as each view says. */
function topicExtensionActions(topic) {
  return Object.entries(topic.extensions || {}).flatMap(([view, said]) => (said.actions || []).map(action => h("button", {
    type: "button",
    onclick: () => extensionAction(view, action, { topic: topic.name }, topic.name),
  }, action.label)));
}

/** The views that failed to say anything about a topic. */
function topicExtensionErrors(topic) {
  return Object.entries(topic.extensionErrors || {}).map(([view, error]) => h("div", { class: "notice warn" },
    "The ", h("strong", null, view), " view failed: ", h("code", null, error)));
}

function topicTable(topics) {
  return table([
    { label: "Topic", value: topic => h("td", { class: "wrap" }, topicLink(topic.name)) },
    { label: "Status", value: topicStatus },
    { label: "Ready", num: true, value: topic => count(topic.queue && topic.queue.ready) },
    { label: "Oldest ready", num: true, value: topic => topic.queue && topic.queue.oldestReadyAt ? since(topic.queue.oldestReadyAt) : "—" },
    { label: "Active", num: true, value: topic => count(topic.queue && topic.queue.active) },
    { label: "Scheduled", num: true, value: topic => count(topic.queue && topic.queue.scheduled) },
    { label: "Retrying", num: true, value: topic => count(topic.queue && topic.queue.retrying) },
    { label: "Suspended", num: true, value: topic => count(topic.queue && topic.queue.suspended) },
    { label: "Failing", num: true, value: topic => count(topic.queue && topic.queue.failing, true) },
    { label: "Dead letters", num: true, value: topic => count(topic.queue && topic.queue.deadLetters, true) },
  ], topics, "No topics.");
}

function showNode(node) {
  const el = document.getElementById("node");
  if (!node) {
    el.replaceChildren();
    return;
  }
  el.replaceChildren(h("span", null, node.name + " #" + node.id),
    node.running ? chip("running", "ok") : chip("stopped", "bad"),
    node.leader ? chip("leader", "info", "This node leads housekeeping") : null,
    state.canMutate === false ? chip("read-only", null, "Operator write actions are disabled for your user") : null);
}

function nodesPanel(self, nodes) {
  const term = (self && self.leaseTermSeconds ? self.leaseTermSeconds : 60) * 1000;
  return panel("Nodes", {
    meta: h("span", { class: "muted" }, nodes.length + " registered"),
    note: self ? ["This node processes ", self.processing && self.processing.length ? self.processing.join(", ") : "no topics",
      ". A node whose heartbeat is older than " + duration(term) + " has stopped or lost the database."] : null,
  }, table([
    { label: "Node", value: node => h("td", { class: "wrap" }, node.name, " ", h("span", { class: "muted" }, "#" + node.id),
      self && node.id === self.id ? [" ", chip("this node", "info")] : null) },
    { label: "Version", value: node => node.version },
    { label: "Heartbeat", value: node => h("td", { class: "nowrap" }, time(node.heartbeatAt),
      age(node.heartbeatAt) > term ? [" ", chip("late", "warn")] : null) },
    { label: "Started", value: node => time(node.startedAt) },
    { label: "Leads", value: node => node.leases && node.leases.length ? h("span", { class: "chips" }, node.leases.map(lease => chip(lease, "info"))) : "—" },
  ], nodes, "No nodes registered."));
}

// --- Topic

function deadLetterState(topic) {
  if (!state.deadLetters[topic]) {
    state.deadLetters[topic] = { cursors: [0], selected: new Set(), filter: null };
  }
  return state.deadLetters[topic];
}

function deadLetterFilterFields(filter) {
  const fields = {};
  if (!filter) {
    return fields;
  }
  for (const key of ["identifier", "error", "failedFrom", "failedUntil"]) {
    if (filter[key]) fields[key] = filter[key];
  }
  return fields;
}

function hasDeadLetterFilter(filter) {
  return Object.keys(deadLetterFilterFields(filter)).length > 0;
}

async function topicView(name) {
  const paging = deadLetterState(name);
  const after = paging.cursors[paging.cursors.length - 1];
  const search = searchState(name);
  const finished = finishedState(name);
  const [topic, dead, overview] = await Promise.all([
    api("topic", { topic: name }),
    api("deadLetters", { topic: name }, { query: Object.assign({ after: after || null, limit: 50 }, deadLetterFilterFields(paging.filter)) }),
    api("overview").catch(() => null),
    loadSearch(name, search),
    loadFinished(name, finished),
  ]);
  if (overview) {
    state.canMutate = overview.canMutate !== false;
    showNode(overview.node);
  }
  const queue = topic.queue;
  const head = h("div", null,
    h("div", { class: "crumbs" }, link("#/", "Overview"), topic.module ? " / " + topic.module : null),
    h("div", { class: "page-head" }, h("h1", null, topic.name), topicStatus(topic),
      editable() ? h("div", { class: "actions" },
        topicExtensionActions(topic),
        topic.pausedAt
          ? h("button", { type: "button", onclick: () => resumeTopic(name) }, "Resume")
          : h("button", { type: "button", onclick: () => pauseTopic(name) }, "Pause…"),
        h("button", { type: "button", class: "danger", onclick: () => purge(name) }, "Purge…"),
        h("button", { type: "button", class: "danger", onclick: () => deleteTopic(name) }, "Delete topic…")) : null));

  const stats = queue ? h("div", { class: "stats" },
    stat("Ready", queue.ready),
    stat("Oldest ready", queue.oldestReadyAt ? since(queue.oldestReadyAt) : "—"),
    stat("Due", queue.due),
    stat("Active", queue.active),
    stat("Scheduled", queue.scheduled),
    stat("Retrying", queue.retrying),
    stat("Suspended", queue.suspended),
    stat("Failing", queue.failing, queue.failing ? "warn" : null),
    stat("Failing since", queue.oldestFailingAt ? since(queue.oldestFailingAt) : "—"),
    stat("Dead letters", queue.deadLetters, queue.deadLetters ? "bad" : null))
    : h("div", { class: "notice" }, "No counts yet: the housekeeping leader takes them every minute.");

  return [
    head,
    topicExtensionErrors(topic),
    stats,
    queue && queue.countedAt ? h("p", { class: "muted" }, "Counts as of ", time(queue.countedAt), ".") : null,
    deadLettersPanel(name, dead, paging),
    tasksPanel(name, search, queue ? queue.suspended : null),
    finishedPanel(name, finished),
    settingsPanel(topic.settings),
  ];
}

function deadLetterFilterChips(filter) {
  const fields = deadLetterFilterFields(filter);
  const names = { identifier: "identifier", error: "error", failedFrom: "failed from", failedUntil: "failed before" };
  const chips = Object.entries(fields).map(([key, val]) => chip(names[key] + ": " + val, "info"));
  return chips.length ? h("span", { class: "chips" }, chips) : null;
}

function deadLettersPanel(topic, page, paging) {
  const letters = page.deadLetters || [];
  const canEdit = editable();
  const filtered = hasDeadLetterFilter(paging.filter);
  const visible = new Set(letters.map(letter => letter.id));
  for (const id of paging.selected) {
    if (!visible.has(id)) paging.selected.delete(id);
  }
  const selectedCount = () => paging.selected.size;
  const reviveSelected = canEdit ? h("button", { type: "button", class: "small", disabled: !selectedCount(), onclick: () => byIds(topic, "revive") }, "Revive selected") : null;
  const discardSelected = canEdit ? h("button", { type: "button", class: "small danger", disabled: !selectedCount(), onclick: () => byIds(topic, "discard") }, "Discard selected…") : null;
  const all = h("input", { type: "checkbox", "aria-label": "Select all on this page", disabled: !letters.length });
  const update = () => {
    if (reviveSelected) reviveSelected.disabled = !selectedCount();
    if (discardSelected) discardSelected.disabled = !selectedCount();
    all.checked = letters.length > 0 && selectedCount() === letters.length;
  };
  all.addEventListener("change", () => {
    letters.forEach(letter => all.checked ? paging.selected.add(letter.id) : paging.selected.delete(letter.id));
    main().querySelectorAll("input[data-dead]").forEach(box => {
      box.checked = all.checked;
    });
    update();
  });
  all.checked = letters.length > 0 && selectedCount() === letters.length;
  const columns = [];
  if (canEdit) {
    columns.push({ label: all, value: letter => {
      const box = h("input", { type: "checkbox", "data-dead": "", checked: paging.selected.has(letter.id), "aria-label": "Select task " + letter.id });
      box.addEventListener("change", () => {
        box.checked ? paging.selected.add(letter.id) : paging.selected.delete(letter.id);
        update();
      });
      return box;
    } });
  }
  columns.push(
    { label: "Task", value: letter => taskLink(letter.id) },
    { label: "Identifier", value: letter => h("td", { class: "wrap mono" }, letter.identifier) },
    { label: "Attempts", num: true, value: letter => count(letter.attempt) },
    { label: "Failed first", value: letter => time(letter.firstFailedAt) },
    { label: "Error", value: letter => h("td", { class: "wrap mono" }, errorSummary(letter.error)) },
  );
  const rows = table(columns, letters, paging.cursors.length > 1 ? "No more dead letters." : filtered ? "No dead letter matches." : "No dead letters.");
  const pager = h("div", { class: "pager" },
    h("button", { type: "button", class: "small", disabled: paging.cursors.length <= 1, onclick: () => {
      paging.cursors = [0];
      paging.selected.clear();
      refresh();
    } }, "First"),
    h("button", { type: "button", class: "small", disabled: paging.cursors.length <= 1, onclick: () => {
      paging.cursors.pop();
      paging.selected.clear();
      refresh();
    } }, "Previous"),
    h("button", { type: "button", class: "small", disabled: page.next === null || page.next === undefined, onclick: () => {
      paging.cursors.push(page.next);
      paging.selected.clear();
      refresh();
    } }, "Next"),
    h("span", { class: "muted" }, "Page " + paging.cursors.length + ", lowest id first"));
  const filterBtn = h("button", { type: "button", class: "small", onclick: () => filterDeadLetters(topic) }, filtered ? "Change filter…" : "Filter…");
  const clearBtn = filtered ? h("button", { type: "button", class: "small ghost", onclick: () => setDeadLetterFilter(topic, null) }, "Clear") : null;
  const bulkActions = canEdit ? [
    reviveSelected, discardSelected,
    filtered
      ? h("button", { type: "button", class: "small", onclick: () => matchingDeadLetters(topic, "revive", paging.filter) }, "Revive matching…")
      : h("button", { type: "button", class: "small", onclick: () => everyDeadLetter(topic, "revive") }, "Revive all…"),
    filtered
      ? h("button", { type: "button", class: "small danger", onclick: () => matchingDeadLetters(topic, "discard", paging.filter) }, "Discard matching…")
      : h("button", { type: "button", class: "small danger", onclick: () => everyDeadLetter(topic, "discard") }, "Discard all…"),
  ] : [];
  return panel("Dead letters", {
    meta: deadLetterFilterChips(paging.filter),
    actions: [filterBtn, clearBtn, ...bulkActions],
  }, rows, pager);
}

function setDeadLetterFilter(topic, filter) {
  const paging = deadLetterState(topic);
  paging.filter = filter && hasDeadLetterFilter(filter) ? filter : null;
  paging.cursors = [0];
  paging.selected.clear();
  refresh();
}

async function filterDeadLetters(topic) {
  const current = deadLetterState(topic).filter || {};
  const filter = await dialog(({ fail }) => {
    const identifier = h("input", { name: "identifier", autocomplete: "off", spellcheck: "false", value: current.identifier || "" });
    const error = h("input", { name: "error", autocomplete: "off", spellcheck: "false", placeholder: "java.net.ConnectException", value: current.error || "" });
    const from = h("input", { name: "failedFrom", type: "datetime-local",
      value: current.failedFrom ? localInput(new Date(current.failedFrom)) : "" });
    const until = h("input", { name: "failedUntil", type: "datetime-local",
      value: current.failedUntil ? localInput(new Date(current.failedUntil)) : "" });
    const submit = h("button", { type: "submit", class: "primary" }, "Filter");
    return {
      body: [h("h2", null, "Filter dead letters"),
        h("p", { class: "muted" }, "Every field you fill in must match. The same filter can be used to revive or discard matching dead letters."),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Identifier"), identifier),
          h("label", { class: "field" }, h("span", null, "Error type or message"), error)),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "First failed from (your time)"), from),
          h("label", { class: "field" }, h("span", null, "First failed before (your time)"), until))],
      submit,
      valid: () => {
        for (const input of [from, until]) {
          if (input.value && isNaN(new Date(input.value).getTime())) {
            fail("Pick a time, or leave it empty.");
            return false;
          }
        }
        return true;
      },
      onsubmit: () => ({
        identifier: identifier.value.trim() || null,
        error: error.value.trim() || null,
        failedFrom: from.value ? new Date(from.value).toISOString() : null,
        failedUntil: until.value ? new Date(until.value).toISOString() : null,
      }),
    };
  });
  if (filter) {
    setDeadLetterFilter(topic, filter);
  }
}

async function matchingDeadLetters(topic, action, filter) {
  const revive = action === "revive";
  const body = deadLetterFilterFields(filter);
  const result = await ask({
    title: (revive ? "Revive" : "Discard") + " matching dead letters",
    message: revive
      ? ["Give every dead letter of ", h("strong", null, topic), " matching the active filter another round of attempts."]
      : ["Give up on every dead letter of ", h("strong", null, topic), " matching the active filter. They finish as failed; this can't be undone."],
    action: revive ? "Revive matching" : "Discard matching",
    danger: !revive,
    typed: revive ? null : topic,
    run: () => api(action, { topic }, { body }),
  });
  if (result) {
    const paging = deadLetterState(topic);
    paging.cursors = [0];
    paging.selected.clear();
    toast((revive ? "Revived " + result.revived : "Discarded " + result.discarded) + " dead letter(s).");
    refresh();
  }
}

async function byIds(topic, action) {
  const paging = deadLetterState(topic);
  const ids = [...paging.selected].sort((a, b) => a - b);
  if (!ids.length) {
    return;
  }
  const revive = action === "revive";
  const run = () => api(action, { topic }, { body: { ids: ids.join(",") } });
  let result;
  if (revive) {
    try {
      result = await run();
    } catch (e) {
      toast(e.message, true);
      return;
    }
  } else {
    result = await ask({
      title: "Discard " + ids.length + " dead letter(s)",
      message: ["Give up on tasks ", ids.map(id => "#" + id).join(", "), ". They finish as failed; this can't be undone."],
      action: "Discard",
      danger: true,
      run,
    });
  }
  if (result) {
    paging.selected.clear();
    toast((revive ? "Revived " + result.revived : "Discarded " + result.discarded) + " dead letter(s).");
    refresh();
  }
}

async function everyDeadLetter(topic, action) {
  const revive = action === "revive";
  const result = await ask({
    title: (revive ? "Revive" : "Discard") + " every dead letter",
    message: revive ? ["Give every dead letter of ", h("strong", null, topic), " another round of attempts."]
      : ["Give up on every dead letter of ", h("strong", null, topic), ". They finish as failed; this can't be undone."],
    action: revive ? "Revive all" : "Discard all",
    danger: !revive,
    typed: revive ? null : topic,
    run: () => api(action, { topic }, { body: { all: "true" } }),
  });
  if (result) {
    deadLetterState(topic).cursors = [0];
    toast((revive ? "Revived " + result.revived : "Discarded " + result.discarded) + " dead letter(s).");
    refresh();
  }
}

// --- Unfinished tasks: search

function searchState(topic) {
  if (!state.searches[topic]) {
    state.searches[topic] = { filter: null, cursors: [0], page: null, stale: true };
  }
  return state.searches[topic];
}

/** The search's fields as the endpoint takes them, as query parameters or in a body. */
function filterFields(filter) {
  const fields = {};
  for (const key of ["identifier", "reference", "group", "header", "createdFrom", "createdUntil"]) {
    if (filter[key]) fields[key] = filter[key];
  }
  if (filter.state && filter.state.length) fields.state = filter.state.join(",");
  return fields;
}

async function loadSearch(topic, search) {
  if (!search.filter || (!search.stale && search.page)) {
    return;
  }
  const after = search.cursors[search.cursors.length - 1];
  search.page = await api("tasks", { topic }, { query: Object.assign({ after: after || null, limit: 50 }, filterFields(search.filter)) });
  search.stale = false;
}

function filterChips(filter) {
  const fields = filterFields(filter);
  const names = { identifier: "identifier", reference: "reference", group: "group", state: "state", header: "header", createdFrom: "created from",
    createdUntil: "created before" };
  const chips = Object.entries(fields).map(([key, val]) => chip(names[key] + ": " + val, "info"));
  return h("span", { class: "chips" }, chips.length ? chips : chip("every unfinished task", "info"));
}

function tasksPanel(topic, search, suspended) {
  const canEdit = editable();
  const open = h("button", { type: "button", class: "small", onclick: () => searchTasks(topic) }, search.filter ? "Change search…" : "Search…");
  // From the last counts, which may be a minute old; the endpoint says how many it released.
  const releaseAll = canEdit && suspended ? h("button", { type: "button", class: "small", onclick: () => releaseEvery(topic) }, "Release all suspended…") : null;
  if (!search.filter) {
    return panel("Unfinished tasks", {
      actions: [open, h("button", { type: "button", class: "small", onclick: () => setSearch(topic, {}) }, "List all"), releaseAll],
      note: "Find tasks by identifier, reference, group, state, a header or when they were pushed. "
        + "Without an identifier or a reference a search reads the topic's whole backlog, so it runs when you ask, not on every refresh.",
    }, h("div", { class: "empty" }, "No search yet."));
  }
  const tasks = (search.page && search.page.tasks) || [];
  const taskCols = [
    { label: "Task", value: task => taskLink(task.id) },
    { label: "Identifier", value: task => h("td", { class: "wrap mono" }, task.identifier) },
    { label: "State", value: task => chip(task.state, BAD.has(task.state) ? "bad" : task.state === "retrying" ? "warn" : "info") },
    { label: "Attempt", num: true, value: task => count(task.attempt) },
    { label: "Runs at", value: task => time(task.runAt) },
    { label: "Created", value: task => time(task.createdAt) },
    { label: "Reference", value: task => h("td", { class: "wrap mono" }, task.reference || "—") },
  ];
  if (canEdit) {
    taskCols.push({ label: h("span", { class: "sr-only" }, "Actions"), value: task => task.state === "active" ? h("td", null)
      : h("div", { class: "actions" },
        task.state === "suspended" ? h("button", { type: "button", class: "small", onclick: () => releaseOne(topic, task.id) }, "Release") : null,
        WAITING.has(task.state) ? h("button", { type: "button", class: "small", onclick: () => runNowOne(topic, task.id) }, "Run now") : null,
        task.state === "dead_letter" ? h("button", { type: "button", class: "small", onclick: () => reviveOne(topic, task.id) }, "Revive") : null,
        task.state === "dead_letter" ? h("button", { type: "button", class: "small danger", onclick: () => discardOne(topic, task.id) }, "Discard…") : null,
        h("button", { type: "button", class: "small danger", onclick: () => cancelOne(topic, task.id) }, "Cancel…")) });
  }
  const rows = table(taskCols, tasks, search.cursors.length > 1 ? "No more tasks." : "No unfinished task matches.");
  const page = search.page || {};
  const go = cursors => {
    search.cursors = cursors;
    search.stale = true;
    refresh();
  };
  const pager = h("div", { class: "pager" },
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go([0]) }, "First"),
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go(search.cursors.slice(0, -1)) }, "Previous"),
    h("button", { type: "button", class: "small", disabled: page.next === null || page.next === undefined,
      onclick: () => go(search.cursors.concat([page.next])) }, "Next"),
    h("button", { type: "button", class: "small ghost", onclick: () => go(search.cursors) }, "Reload"),
    h("span", { class: "muted" }, "Page " + search.cursors.length + ", lowest id first"));
  return panel("Unfinished tasks", {
    meta: filterChips(search.filter),
    actions: [open, h("button", { type: "button", class: "small ghost", onclick: () => setSearch(topic, null) }, "Clear"), releaseAll],
  }, rows, pager);
}

// --- Finished tasks: keyset-paged history search (newest first by default)

function finishedState(topic) {
  if (!state.finished[topic]) {
    state.finished[topic] = { filter: null, cursors: [null], page: null, stale: true };
  }
  return state.finished[topic];
}

/** The finished search's fields as the endpoint takes them, as query parameters. */
function finishedFields(filter) {
  const fields = {};
  for (const key of ["identifier", "reference", "group", "header", "error", "createdFrom", "createdUntil", "completedFrom", "completedUntil"]) {
    if (filter[key]) fields[key] = filter[key];
  }
  if (filter.outcome && filter.outcome.length) fields.outcome = filter.outcome.join(",");
  if (filter.order && filter.order !== "newest") fields.order = filter.order;
  return fields;
}

async function loadFinished(topic, search) {
  if (!search.filter || (!search.stale && search.page)) {
    return;
  }
  const cursor = search.cursors[search.cursors.length - 1];
  search.page = await api("finished", { topic }, {
    query: Object.assign({ cursor: cursor || null, limit: 50 }, finishedFields(search.filter)),
  });
  search.stale = false;
}

function finishedChips(filter) {
  const fields = finishedFields(filter);
  const names = {
    identifier: "identifier", reference: "reference", group: "group", outcome: "outcome", header: "header", error: "error",
    createdFrom: "created from", createdUntil: "created before", completedFrom: "completed from",
    completedUntil: "completed before", order: "order",
  };
  const chips = Object.entries(fields).map(([key, val]) => chip(names[key] + ": " + val, "info"));
  return h("span", { class: "chips" }, chips.length ? chips : chip("all finished tasks", "info"));
}

function outcomeKind(outcome) {
  return outcome === "succeeded" ? "ok" : outcome === "failed" ? "bad" : (outcome === "cancelled" || outcome === "expired") ? "warn" : "info";
}

function finishedPanel(topic, search) {
  const open = h("button", { type: "button", class: "small", onclick: () => searchFinished(topic) }, search.filter ? "Change search…" : "Search…");
  if (!search.filter) {
    return panel("Finished tasks", {
      actions: [open, h("button", { type: "button", class: "small", onclick: () => setFinished(topic, {}) }, "List recent")],
      note: "Find finished tasks by identifier, reference, group, outcome, a header, error, when they were pushed or when they completed. "
        + "Shown newest completed first by default, paged by keyset cursor.",
    }, h("div", { class: "empty" }, "No search yet."));
  }
  const tasks = (search.page && search.page.tasks) || [];
  const rows = table([
    { label: "Task", value: task => taskLink(task.id) },
    { label: "Identifier", value: task => h("td", { class: "wrap mono" }, task.identifier) },
    { label: "Outcome", value: task => chip(task.state, outcomeKind(task.state)) },
    { label: "Attempts", num: true, value: task => count(task.attempt) },
    { label: "Created", value: task => time(task.createdAt) },
    { label: "Completed", value: task => time(task.completedAt) },
    { label: "Reference", value: task => h("td", { class: "wrap mono" }, task.reference || "—") },
  ], tasks, search.cursors.length > 1 ? "No more finished tasks." : "No finished task matches.");
  const page = search.page || {};
  const orderLabel = (page.order || search.filter.order || "newest") === "oldest" ? "oldest first" : "newest first";
  const nextOrder = (search.filter.order || "newest") === "oldest" ? "newest" : "oldest";
  const toggleOrder = h("button", {
    type: "button",
    class: "small ghost",
    onclick: () => setFinished(topic, Object.assign({}, search.filter, { order: nextOrder })),
  }, nextOrder === "oldest" ? "Oldest first" : "Newest first");
  const go = cursors => {
    search.cursors = cursors;
    search.stale = true;
    refresh();
  };
  const pager = h("div", { class: "pager" },
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go([null]) }, "First"),
    h("button", { type: "button", class: "small", disabled: search.cursors.length <= 1, onclick: () => go(search.cursors.slice(0, -1)) }, "Previous"),
    h("button", { type: "button", class: "small", disabled: page.next === null || page.next === undefined,
      onclick: () => go(search.cursors.concat([page.next])) }, "Next"),
    h("button", { type: "button", class: "small ghost", onclick: () => go(search.cursors) }, "Reload"),
    h("span", { class: "muted" }, "Page " + search.cursors.length + ", " + orderLabel));
  return panel("Finished tasks", {
    meta: finishedChips(search.filter),
    actions: [open, toggleOrder, h("button", { type: "button", class: "small ghost", onclick: () => setFinished(topic, null) }, "Clear")],
  }, rows, pager);
}

function setFinished(topic, filter) {
  const search = finishedState(topic);
  search.filter = filter;
  search.cursors = [null];
  search.page = null;
  search.stale = true;
  refresh();
}

async function searchFinished(topic) {
  const current = finishedState(topic).filter || {};
  const filter = await dialog(({ fail }) => {
    const identifier = h("input", { name: "identifier", autocomplete: "off", spellcheck: "false", value: current.identifier || "" });
    const reference = h("input", { name: "reference", autocomplete: "off", spellcheck: "false", value: current.reference || "" });
    const group = h("input", { name: "group", autocomplete: "off", spellcheck: "false", value: current.group || "" });
    const header = h("input", { name: "header", autocomplete: "off", spellcheck: "false", placeholder: "name=value", value: current.header || "" });
    const error = h("input", { name: "error", autocomplete: "off", spellcheck: "false", placeholder: "exception type or message", value: current.error || "" });
    const order = h("select", { name: "order" },
      h("option", { value: "newest", selected: (current.order || "newest") === "newest" }, "Newest completed first"),
      h("option", { value: "oldest", selected: current.order === "oldest" }, "Oldest completed first"));
    const createdFrom = h("input", { name: "createdFrom", type: "datetime-local",
      value: current.createdFrom ? localInput(new Date(current.createdFrom)) : "" });
    const createdUntil = h("input", { name: "createdUntil", type: "datetime-local",
      value: current.createdUntil ? localInput(new Date(current.createdUntil)) : "" });
    const completedFrom = h("input", { name: "completedFrom", type: "datetime-local",
      value: current.completedFrom ? localInput(new Date(current.completedFrom)) : "" });
    const completedUntil = h("input", { name: "completedUntil", type: "datetime-local",
      value: current.completedUntil ? localInput(new Date(current.completedUntil)) : "" });
    const outcomes = OUTCOMES.map(name => h("input", { type: "checkbox", value: name,
      checked: (current.outcome || []).includes(name), "aria-label": name }));
    const submit = h("button", { type: "submit", class: "primary" }, "Search");
    return {
      body: [h("h2", null, "Search finished tasks"),
        h("p", { class: "muted" }, "Every field you fill in must match; leave them all empty to list recent finished tasks."),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Identifier"), identifier),
          h("label", { class: "field" }, h("span", null, "Reference"), reference)),
        h("label", { class: "field" }, h("span", null, "Group"), group),
        h("fieldset", { class: "field" }, h("legend", null, "Outcome (any of)"),
          h("div", { class: "chips" }, outcomes.map(box => h("label", { class: "toggle" }, box, box.value)))),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Header"), header),
          h("label", { class: "field" }, h("span", null, "Error"), error)),
        h("label", { class: "field" }, h("span", null, "Order"), order),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Created from (your time)"), createdFrom),
          h("label", { class: "field" }, h("span", null, "Created before (your time)"), createdUntil)),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Completed from (your time)"), completedFrom),
          h("label", { class: "field" }, h("span", null, "Completed before (your time)"), completedUntil))],
      submit,
      valid: () => {
        if (header.value.trim() && header.value.indexOf("=") < 1) {
          fail("A header is name=value.");
          return false;
        }
        for (const input of [createdFrom, createdUntil, completedFrom, completedUntil]) {
          if (input.value && isNaN(new Date(input.value).getTime())) {
            fail("Pick a time, or leave it empty.");
            return false;
          }
        }
        return true;
      },
      onsubmit: () => ({
        identifier: identifier.value.trim() || null,
        reference: reference.value.trim() || null,
        group: group.value.trim() || null,
        header: header.value.trim() || null,
        error: error.value.trim() || null,
        order: order.value,
        outcome: outcomes.filter(box => box.checked).map(box => box.value),
        createdFrom: createdFrom.value ? new Date(createdFrom.value).toISOString() : null,
        createdUntil: createdUntil.value ? new Date(createdUntil.value).toISOString() : null,
        completedFrom: completedFrom.value ? new Date(completedFrom.value).toISOString() : null,
        completedUntil: completedUntil.value ? new Date(completedUntil.value).toISOString() : null,
      }),
    };
  });
  if (filter) {
    setFinished(topic, filter);
  }
}

/** Revives one dead-lettered task. */
async function reviveOne(topic, id) {
  let result;
  try {
    result = await api("revive", { topic }, { body: { ids: String(id) } });
  } catch (e) {
    toast(e.message, true);
    return;
  }
  toast(result.revived ? "Revived task #" + id + "." : "Task #" + id + " is no longer a dead letter.");
  searchState(topic).stale = true;
  refresh();
}

/** Discards one dead-lettered task after asking. */
async function discardOne(topic, id) {
  const result = await ask({
    title: "Discard task #" + id,
    message: ["Give up on task #" + id + " of ", h("strong", null, topic), ". It finishes as failed; this can't be undone."],
    action: "Discard",
    danger: true,
    run: () => api("discard", { topic }, { body: { ids: String(id) } }),
  });
  if (result) {
    toast(result.discarded ? "Discarded task #" + id + "." : "Task #" + id + " is no longer a dead letter.", !result.discarded);
    searchState(topic).stale = true;
    refresh();
  }
}

/** Releases one suspended task: it becomes ready and runs again. */
async function releaseOne(topic, id) {
  let result;
  try {
    result = await api("release", { topic }, { body: { ids: String(id) } });
  } catch (e) {
    toast(e.message, true);
    return;
  }
  toast(result.released ? "Released task #" + id + "." : "Task #" + id + " is no longer suspended.");
  searchState(topic).stale = true;
  refresh();
}

/**
 * Makes one delayed or retrying task ready now. It keeps its attempts, so a further failure backs
 * off from where it was.
 */
async function runNowOne(topic, id) {
  let result;
  try {
    result = await api("runNow", { topic }, { body: { ids: String(id) } });
  } catch (e) {
    toast(e.message, true);
    return;
  }
  toast(result.madeReady ? "Task #" + id + " is ready to run." : "Task #" + id + " no longer waits for a time.");
  searchState(topic).stale = true;
  refresh();
}

/**
 * Cancels one unfinished task after asking: it leaves the queue and never runs. A task a node
 * claimed meanwhile is left to finish, and the toast says so.
 */
async function cancelOne(topic, id) {
  const result = await ask({
    title: "Cancel task #" + id,
    message: ["Take task #" + id + " of ", h("strong", null, topic), " out of the queue. It finishes as cancelled and never runs; this can't be undone."],
    action: "Cancel task",
    danger: true,
    run: () => api("cancel", { topic }, { body: { ids: String(id) } }),
  });
  if (result) {
    toast(result.cancelled ? "Cancelled task #" + id + "." : "Task #" + id + " is running or finished, so it wasn't cancelled.", !result.cancelled);
    searchState(topic).stale = true;
    refresh();
  }
}

async function releaseEvery(topic) {
  const result = await ask({
    title: "Release every suspended task",
    message: ["Make every suspended task of ", h("strong", null, topic), " ready, so it runs again with the attempts it has."],
    action: "Release all",
    run: () => api("release", { topic }, { body: { all: "true" } }),
  });
  if (result) {
    toast("Released " + result.released + " suspended task(s).");
    searchState(topic).stale = true;
    refresh();
  }
}

function setSearch(topic, filter) {
  const search = searchState(topic);
  search.filter = filter;
  search.cursors = [0];
  search.page = null;
  search.stale = true;
  refresh();
}

async function searchTasks(topic) {
  const current = searchState(topic).filter || {};
  const filter = await dialog(({ fail }) => {
    const identifier = h("input", { name: "identifier", autocomplete: "off", spellcheck: "false", value: current.identifier || "" });
    const reference = h("input", { name: "reference", autocomplete: "off", spellcheck: "false", value: current.reference || "" });
    const group = h("input", { name: "group", autocomplete: "off", spellcheck: "false", value: current.group || "" });
    const header = h("input", { name: "header", autocomplete: "off", spellcheck: "false", placeholder: "name=value", value: current.header || "" });
    const from = h("input", { name: "createdFrom", type: "datetime-local",
      value: current.createdFrom ? localInput(new Date(current.createdFrom)) : "" });
    const until = h("input", { name: "createdUntil", type: "datetime-local",
      value: current.createdUntil ? localInput(new Date(current.createdUntil)) : "" });
    const states = STATES.map(name => h("input", { type: "checkbox", value: name, checked: (current.state || []).includes(name),
      "aria-label": name }));
    const submit = h("button", { type: "submit", class: "primary" }, "Search");
    return {
      body: [h("h2", null, "Search unfinished tasks"),
        h("p", { class: "muted" }, "Every field you fill in must match; leave them all empty to list every unfinished task."),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Identifier"), identifier),
          h("label", { class: "field" }, h("span", null, "Reference"), reference)),
        h("label", { class: "field" }, h("span", null, "Group"), group),
        h("fieldset", { class: "field" }, h("legend", null, "State (any of)"),
          h("div", { class: "chips" }, states.map(box => h("label", { class: "toggle" }, box, box.value)))),
        h("label", { class: "field" }, h("span", null, "Header"), header),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Created from (your time)"), from),
          h("label", { class: "field" }, h("span", null, "Created before (your time)"), until))],
      submit,
      valid: () => {
        if (header.value.trim() && header.value.indexOf("=") < 1) {
          fail("A header is name=value.");
          return false;
        }
        for (const input of [from, until]) {
          if (input.value && isNaN(new Date(input.value).getTime())) {
            fail("Pick a time, or leave it empty.");
            return false;
          }
        }
        return true;
      },
      onsubmit: () => ({
        identifier: identifier.value.trim() || null,
        reference: reference.value.trim() || null,
        group: group.value.trim() || null,
        header: header.value.trim() || null,
        state: states.filter(box => box.checked).map(box => box.value),
        createdFrom: from.value ? new Date(from.value).toISOString() : null,
        createdUntil: until.value ? new Date(until.value).toISOString() : null,
      }),
    };
  });
  if (filter) {
    setSearch(topic, filter);
  }
}

function localInput(date) {
  const pad = n => String(n).padStart(2, "0");
  return date.getFullYear() + "-" + pad(date.getMonth() + 1) + "-" + pad(date.getDate()) + "T" + pad(date.getHours()) + ":" + pad(date.getMinutes());
}

async function purge(topic) {
  const result = await dialog(({ fail }) => {
    const outcome = h("select", { name: "outcome" }, OUTCOMES.map(o => h("option", { value: o }, o)));
    const before = h("input", { name: "before", type: "datetime-local", required: true, value: localInput(new Date(Date.now() - 30 * 86400000)) });
    const typed = h("input", { autocomplete: "off", spellcheck: "false", "aria-label": "Type " + topic + " to confirm" });
    const submit = h("button", { type: "submit", class: "danger solid", disabled: true }, "Purge");
    typed.addEventListener("input", () => {
      submit.disabled = typed.value !== topic;
    });
    return {
      body: [h("h2", null, "Purge " + topic),
        h("p", null, "Deletes finished tasks with this outcome that finished before the time, as retention does. This can't be undone."),
        h("div", { class: "row" },
          h("label", { class: "field" }, h("span", null, "Outcome"), outcome),
          h("label", { class: "field" }, h("span", null, "Finished before (your time)"), before)),
        h("label", { class: "field" }, h("span", null, "Type ", h("code", null, topic), " to confirm"), typed)],
      submit,
      valid: () => {
        if (!before.value || isNaN(new Date(before.value).getTime())) {
          fail("Pick a time.");
          return false;
        }
        return true;
      },
      onsubmit: () => api("purge", { topic }, { body: { outcome: outcome.value, before: new Date(before.value).toISOString() } }),
    };
  });
  if (result) {
    toast("Purged " + number(result.purged) + " task(s).");
    refresh();
  }
}

async function deleteTopic(topic) {
  const result = await ask({
    title: "Delete " + topic,
    message: ["Deletes the topic with its history, on every node. It must have no unfinished tasks. ",
      "A node whose configuration registers it creates it again when it starts, so remove it there first."],
    action: "Delete topic",
    danger: true,
    typed: topic,
    run: () => api("deleteTopic", { topic }),
  });
  if (result) {
    toast("Deleted " + topic + " and " + number(result.deletedTasks) + " finished task(s).");
    location.hash = "#/";
  }
}

const SOURCES = {
  "default": ["default", null],
  "global-defaults": ["global defaults", "info"],
  "module-defaults": ["module defaults", "info"],
  "topic": ["topic", "ok"],
  "code": ["code", "ok"],
  "override": ["override", "warn"],
};

function settingsPanel(settings) {
  const rows = Object.entries(settings || {}).map(([key, setting]) => ({ key, value: setting.value, source: setting.source }));
  return panel("Settings", {
    note: "Where each came from: the library's default, TaskGlobals, module defaults, the topic's code, or a pgtasks.topics.* override.",
  }, table([
    { label: "Setting", value: row => h("td", { class: "mono" }, row.key) },
    { label: "Value", value: row => h("td", { class: "wrap mono" }, row.value) },
    { label: "From", value: row => chip(...(SOURCES[row.source] || [row.source, null])) },
  ], rows, "This node doesn't run the topic, so it doesn't know its settings."));
}

// --- Task

/** The endpoint gives an error as an object with a type, a message and a stack; older ones as JSON text. */
function parseError(text) {
  if (!text || text === HIDDEN) {
    return null;
  }
  if (typeof text === "object") {
    return text;
  }
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === "object" ? parsed : { message: String(parsed) };
  } catch (e) {
    return { message: text };
  }
}

function errorSummary(text) {
  if (text === HIDDEN) {
    return value(text);
  }
  const error = parseError(text);
  if (!error) {
    return "—";
  }
  return [error.type || "", error.type && error.message ? ": " : "", value(error.message || "")];
}

function errorBlock(text) {
  if (text === HIDDEN) {
    return value(text);
  }
  const error = parseError(text);
  if (!error) {
    return "—";
  }
  const stack = error.stack || error.stackTrace;
  return h("div", null,
    error.type ? h("div", { class: "mono" }, h("strong", null, error.type)) : null,
    error.message !== undefined ? h("pre", null, error.message === HIDDEN ? value(HIDDEN) : String(error.message)) : null,
    stack ? h("details", null, h("summary", null, "Stack"), h("pre", null, Array.isArray(stack) ? stack.join("\n") : String(stack))) : null);
}

async function taskView(idText) {
  if (!/^\d+$/.test(idText)) {
    return h("div", { class: "notice bad" }, "A task id is a number.");
  }
  let task;
  let flow = null;
  try {
    const requests = [
      api("task", { id: idText }),
      api("flow", { id: idText }, { query: { limit: 100 } }).catch(() => null),
    ];
    if (state.canMutate === null) {
      requests.push(api("overview").catch(() => null));
    }
    const [loadedTask, loadedFlow, overview] = await Promise.all(requests);
    task = loadedTask;
    flow = loadedFlow;
    if (overview) {
      state.canMutate = overview.canMutate !== false;
      showNode(overview.node);
    }
  } catch (e) {
    if (e.status === 404) {
      return [h("div", { class: "crumbs" }, link("#/", "Overview")),
        h("div", { class: "notice" }, "No task #" + idText + ". Finished tasks are deleted after their topic's retention.")];
    }
    throw e;
  }
  const hidden = [task.payload, task.output].includes(HIDDEN) || Object.values(task.headers || {}).includes(HIDDEN)
    || (typeof task.error === "string" ? task.error.includes(HIDDEN) : Boolean(task.error && task.error.message === HIDDEN));
  const fields = [
    ["Topic", topicLink(task.topic)],
    ["Identifier", h("span", { class: "mono" }, task.identifier)],
    ["State", chip(task.state, BAD.has(task.state) ? "bad" : task.finished ? "ok" : "info")],
    ["Attempt", number(task.attempt)],
    ["Failures", task.failures ? [number(task.failures), task.firstFailedAt ? [", first ", time(task.firstFailedAt)] : null] : "0"],
    ["Run at", time(task.runAt)],
    ["Expires at", time(task.expiresAt)],
    ["Priority", number(task.priority)],
    ["Node", task.node === null || task.node === undefined ? "—" : "#" + task.node],
    ["Created", time(task.createdAt)],
    ["Completed", time(task.completedAt)],
    ["Reference", task.reference ? h("span", { class: "mono" }, task.reference) : "—"],
    ["Group", task.group ? h("span", { class: "mono" }, task.group) : "—"],
    ["Parent", taskLink(task.parentId)],
    ["Root", taskLink(task.rootId)],
    ["Payload type", task.payloadType ? h("span", { class: "mono" }, task.payloadType) : "—"],
  ];
  const headers = Object.entries(task.headers || {});
  const flowTasks = (flow && flow.tasks) || [];
  const flowSection = flowTasks.length > 1 ? panel("Flow", {
    meta: h("span", { class: "muted" }, flowTasks.length + " tasks from root #" + flow.rootId + (flow.truncated ? " (truncated)" : "")),
  }, table([
    { label: "Task", value: each => h("td", { class: "nowrap" }, taskLink(each.id), each.id === task.id ? [" ", chip("this task", "info")] : null) },
    { label: "Topic", value: each => h("td", { class: "wrap" }, topicLink(each.topic)) },
    { label: "Identifier", value: each => h("td", { class: "wrap mono" }, each.identifier) },
    { label: "State", value: each => chip(each.state, BAD.has(each.state) ? "bad" : each.finished ? "ok" : each.state === "retrying" ? "warn" : "info") },
    { label: "Parent", value: each => taskLink(each.parentId) },
    { label: "Created", value: each => time(each.createdAt) },
    { label: "Completed", value: each => time(each.completedAt) },
  ], flowTasks, "No related tasks.")) : null;
  const dead = !task.finished && task.state === "dead_letter";
  // Editing a payload needs it shown: hidden values (show-values) hide the action too.
  const actions = editable() ? [
    dead ? h("button", { type: "button", class: "small", onclick: () => reviveOne(task.topic, task.id) }, "Revive") : null,
    dead && task.payload !== HIDDEN ? h("button", { type: "button", class: "small", onclick: () => editAndRevive(task) }, "Edit & revive…") : null,
    dead ? h("button", { type: "button", class: "small danger", onclick: () => discardOne(task.topic, task.id) }, "Discard…") : null,
    task.state === "suspended" ? h("button", { type: "button", class: "small", onclick: () => releaseOne(task.topic, task.id) }, "Release") : null,
    WAITING.has(task.state) ? h("button", { type: "button", class: "small", onclick: () => runNowOne(task.topic, task.id) }, "Run now") : null,
    task.finished || dead ? h("button", { type: "button", class: "small", onclick: () => replayOne(task) }, "Replay…") : null,
    !task.finished && task.state !== "active"
      ? h("button", { type: "button", class: "small danger", onclick: () => cancelOne(task.topic, task.id) }, "Cancel…") : null,
  ].filter(Boolean) : [];
  return [
    h("div", { class: "crumbs" }, link("#/", "Overview"), " / ", topicLink(task.topic)),
    h("div", { class: "page-head" }, h("h1", null, "Task #" + task.id),
      actions.length ? h("div", { class: "actions" }, actions) : null),
    hidden ? h("div", { class: "notice" }, "Payloads, outputs and error messages are hidden by ",
      h("code", null, "management.endpoint.tasks.show-values"), ". Error types are still shown.") : null,
    h("div", { class: "grid" },
      panel("Task", null, h("div", { class: "panel-body" }, h("dl", { class: "kv" }, fields.map(([k, v]) => [h("dt", null, k), h("dd", null, v)])))),
      h("div", null,
        panel("Error", null, h("div", { class: "panel-body" }, errorBlock(task.error))),
        panel("Payload", null, h("div", { class: "panel-body" }, task.payload === HIDDEN ? value(HIDDEN) : task.payload === null ? "—" : h("pre", null, task.payload))),
        task.output !== null && task.output !== undefined
          ? panel("Output", null, h("div", { class: "panel-body" }, task.output === HIDDEN ? value(HIDDEN) : h("pre", null, task.output))) : null,
        panel("Headers", null, table([
          { label: "Name", value: ([name]) => h("td", { class: "mono" }, name) },
          { label: "Value", value: ([, val]) => h("td", { class: "wrap mono" }, value(val)) },
        ], headers, "No headers.")))),
    flowSection,
  ];
}

/** Whether the text parses as JSON: such a payload is checked as JSON before it is sent. */
function isJson(text) {
  try {
    JSON.parse(text);
    return true;
  } catch (e) {
    return false;
  }
}

/**
 * Edits a dead letter's payload and revives it, after the task id is typed. The text is sent as
 * it is typed, never re-serialized (that would round large numbers); the server decodes it with
 * the topic's codec before anything changes, and its refusal shows in the dialog.
 */
async function editAndRevive(task) {
  const original = task.payload === null || task.payload === undefined ? "" : task.payload;
  const json = original !== "" && isJson(original);
  const confirmation = String(task.id);
  const result = await dialog(({ fail }) => {
    const editor = h("textarea", { class: "editor", rows: 14, spellcheck: "false", autocomplete: "off", "aria-label": "Payload", value: original });
    const submit = h("button", { type: "submit", class: "danger solid", disabled: true }, "Save and revive");
    const typed = h("input", { autocomplete: "off", spellcheck: "false", inputmode: "numeric", "aria-label": "Type " + confirmation + " to confirm" });
    typed.addEventListener("input", () => {
      submit.disabled = typed.value !== confirmation;
    });
    return {
      wide: true,
      body: [h("h2", null, "Edit and revive task #" + task.id),
        h("p", null, "Replace the payload of dead letter #" + task.id + " of ", h("strong", null, task.topic),
          " and give it a fresh round of attempts. The old payload isn't kept; this can't be undone."),
        h("label", { class: "field" }, h("span", null, "Payload, as stored" + (task.payloadType ? " (type " + task.payloadType + ")" : "")), editor),
        h("p", { class: "muted" }, json
          ? "It must stay JSON. The topic's codec on the server decodes it before anything is saved."
          : "The topic's codec on the server decodes it before anything is saved."),
        h("label", { class: "field" }, h("span", null, "Type ", h("code", null, confirmation), " to confirm"), typed)],
      submit,
      valid: () => {
        if (json && !isJson(editor.value)) {
          fail("This isn't JSON any more: fix it, or cancel.");
          return false;
        }
        return true;
      },
      onsubmit: async () => {
        try {
          return await api("reviveWithPayload", { id: task.id }, { body: { payload: editor.value } });
        } catch (e) {
          fail(e.message);
          return undefined;
        }
      },
    };
  });
  if (result) {
    toast("Revived task #" + task.id + " with the edited payload.");
    searchState(task.topic).stale = true;
    refresh();
  }
}

/** Pushes a finished or dead-lettered task again, as a new task that is its child in the flow. */
async function replayOne(task) {
  const result = await ask({
    title: "Replay task #" + task.id,
    message: ["Push a new task to ", h("strong", null, task.topic), " with the identifier, payload, headers, reference and group of #" + task.id
      + ". It runs again as #" + task.id + "'s child in its flow" + (task.finished ? "" : ", beside the dead letter, which stays") + "."],
    action: "Replay",
    run: () => api("replay", { id: task.id }, { body: {} }),
  });
  if (result) {
    toast("Replayed task #" + task.id + " as #" + result.replayed + ".");
    location.hash = "#/tasks/" + result.replayed;
  }
}

// ---------------------------------------------------------------------------------------------
// Chrome: theme, live refresh, task lookup

const THEMES = ["auto", "light", "dark"];

function storage(key, val) {
  try {
    if (val === undefined) {
      return localStorage.getItem("pgtasks." + key);
    }
    localStorage.setItem("pgtasks." + key, val);
  } catch (e) {
    // Private windows and blocked storage: the page works without it.
  }
  return null;
}

function applyTheme(theme) {
  if (theme === "light" || theme === "dark") {
    document.documentElement.setAttribute("data-theme", theme);
  } else {
    document.documentElement.removeAttribute("data-theme");
  }
  const button = document.getElementById("theme");
  button.textContent = theme === "light" ? "Light" : theme === "dark" ? "Dark" : "Auto";
  button.setAttribute("aria-label", "Theme: " + button.textContent);
}

function live(on) {
  clearInterval(state.timer);
  state.timer = on ? setInterval(() => {
    // Not while a dialog is open, or while typing in the page's own search box.
    const typing = document.activeElement && main().contains(document.activeElement) && document.activeElement.matches("input, select, textarea");
    if (!document.hidden && !document.getElementById("dialog").open && !typing) {
      refresh();
    }
  }, REFRESH_MS) : null;
}

function start() {
  let theme = storage("theme") || "auto";
  applyTheme(theme);
  document.getElementById("theme").addEventListener("click", () => {
    theme = THEMES[(THEMES.indexOf(theme) + 1) % THEMES.length];
    storage("theme", theme);
    applyTheme(theme);
  });
  const refreshBox = document.getElementById("refresh");
  refreshBox.checked = storage("live") !== "off";
  live(refreshBox.checked);
  refreshBox.addEventListener("change", () => {
    storage("live", refreshBox.checked ? "on" : "off");
    live(refreshBox.checked);
  });
  document.getElementById("lookup").addEventListener("submit", event => {
    event.preventDefault();
    const input = document.getElementById("lookup-id");
    const id = input.value.trim().replace(/^#/, "");
    if (/^\d+$/.test(id)) {
      location.hash = "#/tasks/" + id;
      input.value = "";
    } else {
      toast("A task id is a number.", true);
    }
  });
  window.addEventListener("hashchange", () => {
    render();
    main().focus({ preventScroll: true });
  });
  render();
}

start();
