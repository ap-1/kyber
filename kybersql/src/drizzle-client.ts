/** OID overrides for clients reading PostgreSQL text without the Drizzle selection. */
export const drizzleParsers = {
  1082: (day: string) => day,
  1114(timestamp: string): Date {
    const match = /^(\d{4,6})-(\d\d-\d\d)[ T](\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?$/.exec(timestamp);
    if (!match) throw new TypeError("Invalid PostgreSQL timestamp");
    const year = Number(match[1]);
    const iso = (year < 10000 ? String(year).padStart(4, "0") : "+" + String(year).padStart(6, "0"))
      + "-" + match[2] + "T" + match[3] + "." + (match[4] ?? "").padEnd(3, "0").slice(0, 3) + "Z";
    const date = new Date(iso);
    if (!year || !Number.isFinite(date.valueOf()) || date.toISOString() !== iso) throw new TypeError("Invalid PostgreSQL timestamp");
    return date;
  },
};
