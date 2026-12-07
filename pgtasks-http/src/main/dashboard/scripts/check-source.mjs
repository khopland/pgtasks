// Rules the dashboard's source keeps, checked before every build (the bundle can't be checked:
// React's own code mentions innerHTML).
//
// - Text from the server goes into the page as text: no HTML from strings, no code from strings.
// - Styles come from app.css: the page's Content-Security-Policy has no 'unsafe-inline'.
// - The endpoint is called only through api/client.ts, by a route in api/routes.ts.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";

const root = new URL("../src", import.meta.url).pathname;
const forbidden = [
  [/dangerouslySetInnerHTML/, "no HTML from strings"],
  [/\b(innerHTML|outerHTML|insertAdjacentHTML|srcdoc|setHTML)\b/, "no HTML from strings"],
  [/document\.write/, "no HTML from strings"],
  [/\beval\s*\(|new\s+Function\b/, "no code from strings"],
  [/<style\b/, "styles belong in app.css"],
  [/\bXMLHttpRequest\b|\bWebSocket\b|\bEventSource\b|navigator\.sendBeacon/, "call the endpoint through api/client.ts"],
];
const fetchAllowed = new Set(["api/client.ts"]);

function files(dir) {
  return readdirSync(dir).flatMap(name => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? files(path) : [path];
  });
}

const problems = [];
for (const file of files(root).filter(path => /\.(ts|tsx)$/.test(path))) {
  const name = relative(root, file);
  const lines = readFileSync(file, "utf8").split("\n");
  lines.forEach((line, index) => {
    for (const [pattern, why] of forbidden) {
      if (pattern.test(line)) {
        problems.push(`${name}:${index + 1}: ${why}: ${line.trim()}`);
      }
    }
    if (/\bfetch\s*\(/.test(line) && !fetchAllowed.has(name)) {
      problems.push(`${name}:${index + 1}: call the endpoint through api/client.ts: ${line.trim()}`);
    }
  });
}
if (problems.length) {
  console.error(problems.join("\n"));
  process.exit(1);
}
console.log("check-source: ok");
