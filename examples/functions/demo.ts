// Two users of the function server, through the browser client. Start the server first (README.md).
import { createHmac } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { ApiError, connect } from "../../kybersql/src/browser.ts";
import type { Api } from "./api.ts";

// A token as an identity provider would sign it, with the server's secret.
function token(sub: string): string {
  const part = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const body = `${part({ alg: "HS256", typ: "JWT" })}.${part({ sub, role: "authenticated", exp: Math.floor(Date.now() / 1000) + 3600 })}`;
  return `${body}.${createHmac("sha256", process.env.JWT_SECRET!).update(body).digest("base64url")}`;
}

const url = "http://127.0.0.1:3000";
const ada = connect<Api>(url, { token: () => token("ada") });
const bo = connect<Api>(url, { token: () => token("bo") });

await ada.join_org({ org: 1 });
await using todos = await ada.org_todos.watch({ org: 1 }, {
  onValue: (rows) => console.log("ada's org:", rows.map((t) => t.title).join(", ")),
});
console.log("first result:", todos.data.length, "rows");

await ada.add_todo({ org: 1, title: "Ship the server" });
const notes = await ada.$upload(new Blob(["# Launch notes"], { type: "text/markdown" }), "notes.md");
console.log("uploaded:", notes.key.replace(/[0-9a-f-]{36}$/, "<uuid>"));
await ada.add_todo({ org: 1, title: "Read the notes", attachment: notes.key });

const refused = (p: Promise<unknown>) => p.catch((e) => e instanceof ApiError && console.log(`bo: ${e.status} ${e.message}`));
await refused(bo.org_todos({ org: 1 }));
await bo.join_org({ org: 1 });
await refused(bo.add_todo({ org: 1, title: "Mine now", attachment: notes.key }));
await sleep(500);
