import { prettyJson } from "../lib/format";
import { CopyButton } from "./ui";

type Token = { text: string; kind: "key" | "string" | "number" | "literal" | "punct" | "space" };

/** Splits pretty-printed JSON into tokens to colour; every token stays text. */
function tokens(json: string): Token[] {
  const out: Token[] = [];
  const pattern = /("(?:\\.|[^"\\])*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b|([{}[\],:])|(\s+)/g;
  let match: RegExpExecArray | null;
  let last = 0;
  while ((match = pattern.exec(json))) {
    if (match.index > last) {
      out.push({ text: json.slice(last, match.index), kind: "punct" });
    }
    if (match[1] !== undefined) {
      out.push({ text: match[1], kind: match[2] ? "key" : "string" });
      if (match[2]) {
        out.push({ text: match[2], kind: "punct" });
      }
    } else if (match[3] !== undefined) {
      out.push({ text: match[3], kind: "number" });
    } else if (match[4] !== undefined) {
      out.push({ text: match[4], kind: "literal" });
    } else if (match[5] !== undefined) {
      out.push({ text: match[5], kind: "punct" });
    } else {
      out.push({ text: match[0], kind: "space" });
    }
    last = pattern.lastIndex;
  }
  if (last < json.length) {
    out.push({ text: json.slice(last), kind: "punct" });
  }
  return out;
}

/** A payload or output: JSON pretty-printed and coloured, anything else as it is. */
export function CodeBlock({ text, maxHeight }: { text: string; maxHeight?: boolean }) {
  const pretty = prettyJson(text);
  return (
    <div className="code">
      <div className="code-tools">
        <CopyButton text={text} label="Copy as stored" />
      </div>
      <pre className={maxHeight === false ? undefined : "code-scroll"}>
        {pretty
          ? tokens(pretty).map((token, index) => (
            <span key={index} className={"tok-" + token.kind}>
              {token.text}
            </span>
          ))
          : text}
      </pre>
    </div>
  );
}
