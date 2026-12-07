/**
 * Every call the page makes to the tasks endpoint, as method and path below it. The build writes
 * this table to routes.json, and the Java tests call each route to check it exists.
 */
export const ROUTES = {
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
  extensionRow: ["GET", "/extensions/{view}/row"],
  extensionAction: ["POST", "/extensions/{view}/{action}"],
} as const satisfies Record<string, readonly ["GET" | "POST" | "DELETE", string]>;

export type RouteName = keyof typeof ROUTES;
