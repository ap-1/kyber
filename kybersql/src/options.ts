/** Startup parameters that are not a session's settings, or that the worker takes care of itself: a role a subscription already runs as, the server's own encoding. */
const NOT_SETTINGS = new Set(["application_name", "client_encoding", "database", "options", "replication", "role", "session_authorization", "user"]);
/** Kyber's own settings are read where a subscription is made, on the client's connection, and limit the worker, not a run. */
const notSetting = (name: string) => NOT_SETTINGS.has(name.toLowerCase()) || name.toLowerCase().startsWith("kyber.");

/**
 * The settings startup parameters give a session, for a live query, which runs under the worker's: what `options` sets, as `-c name=value` or `--name=value` with a backslash before a space, then the other parameters, which a server applies after it. A word that is no switch is passed over: it is for something in front of the server. A switch that sets something else cannot be sent, and is refused rather than dropped. What a client pins on each connection goes between the two, as a startup parameter does.
 */
export function sessionSettings(params: Record<string, string> | undefined, pinned: Readonly<Record<string, string>> = {}): Record<string, string> {
  const out: Record<string, string> = {};
  const words: string[] = [];
  let word: string | undefined;
  const line = params?.options ?? "";
  for (let i = 0; i < line.length; i++) {
    if (/\s/.test(line[i]!)) {
      if (word !== undefined) words.push(word);
      word = undefined;
    } else {
      if (line[i] === "\\" && i + 1 < line.length) i++;
      word = (word ?? "") + line[i];
    }
  }
  if (word !== undefined) words.push(word);
  for (let i = 0; i < words.length; i++) {
    let w = words[i]!;
    // A word that isn't a switch sets nothing in Postgres, which refuses it; it is for something in front of the server, such as Neon's proxy, which reads `endpoint=<id>` from it, so a session has nothing to take from it.
    if (!w.startsWith("-")) continue;
    if (w === "-c") w = `--${words[++i] ?? ""}`;
    else if (w.startsWith("-c")) w = `--${w.slice(2)}`;
    const eq = w.indexOf("=");
    if (!w.startsWith("--") || eq < 0) throw new TypeError(`A live query cannot take the connection's option "${words[i]}", which is not -c name=value`);
    const name = w.slice(2, eq).replaceAll("-", "_");
    if (!notSetting(name)) out[name] = w.slice(eq + 1);
  }
  Object.assign(out, pinned);
  for (const [k, v] of Object.entries(params ?? {})) if (!notSetting(k)) out[k] = v;
  return out;
}
