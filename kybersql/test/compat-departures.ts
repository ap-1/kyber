// node:test for kybersql's tests under the compat adapter (compat-adapter.ts). A test that expects the
// class's own reading of a value, where the postgres.js-compatible `sql` reads it otherwise on purpose,
// runs as a todo with the reason; test/compat.test.ts checks what the compatible `sql` does there.
import * as nodeTest from "node:test";

export { after, afterEach, before, beforeEach, describe, mock, suite } from "node:test";

/** Each awaited query the same as its live one, on the compatible `sql`: postgres.js loads a database's types once. */
const LOADED_ONCE = "postgres.js loads a database's types once, so a type created after that is text, awaited and live alike";
const STYLES = "the exact types refuse a date, a time or an interval in another DateStyle or IntervalStyle, where the class gives its text";

/** The class's tests the compatible `sql` departs from, by name, and why. */
const DEPARTURES: Record<string, string> = {
  "a watch() right after an un-awaited close() of the last one, its columns' type to be learned": LOADED_ONCE,
  "a domain's column reads as a query reads it": `${LOADED_ONCE}: the test before it loads them`,
  "a live query decodes them too": "postgres.js reads an hstore as text, awaited and live alike",
  "a URL's options, and PGOPTIONS's, a value with a space in it, and a parameter over them": "postgres.js does not read PGOPTIONS",
  "a client's connection option: DateStyle = German": STYLES,
  "a client's connection option: DateStyle = SQL, DMY": STYLES,
  "a client's connection option: IntervalStyle = iso_8601": STYLES,
  "a role's DateStyle under the one a client pins, and a role's text settings": STYLES,
};

type Test = typeof nodeTest.test;

/** `test` or `it`, a departing test made a todo with its reason. */
function departing(run: Test): Test {
  const wrapped = (...args: unknown[]) => {
    const why = typeof args[0] === "string" ? DEPARTURES[args[0]] : undefined;
    if (why === undefined) return (run as (...a: unknown[]) => unknown)(...args);
    const [name, options, fn] = args;
    return typeof options === "function" ? run(name as string, { todo: why }, options as never) : run(name as string, { ...(options as object), todo: why }, fn as never);
  };
  return Object.assign(wrapped, run) as unknown as Test;
}

export const test = departing(nodeTest.test);
export const it = departing(nodeTest.it);
export default test;
