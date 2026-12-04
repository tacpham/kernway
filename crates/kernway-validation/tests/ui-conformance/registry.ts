// The named functions the conformance vectors call. A server implementing kernway-ui validation
// registers the same names with the same behaviour (README.md).
import type { UiRegistry } from "../src/schema/types.ts";

export const registry: UiRegistry = {
  rules: {
    // Numbers that are not even fail.
    even: (v) => (typeof v === "number" && v % 2 !== 0 ? {} : null),
    // /from must not be after /to; passes while either is missing.
    dateOrder: (_v, ctx) => {
      const from = ctx.get("/from");
      const to = ctx.get("/to");
      return typeof from === "string" && typeof to === "string" && from > to ? {} : null;
    },
    // 10 digits starting with 0; its own code and params.
    vnPhone: (v) => (typeof v === "string" && !/^0\d{9}$/.test(v) ? { code: "phone", params: { digits: 10 } } : null),
  },
  predicates: {
    isCompany: (root) => (root as { type?: unknown } | null)?.type === "company",
  },
  dates: {
    // Saturdays, Sundays and 2026-12-25.
    closedDays: (day) => day === "2026-12-25" || [0, 6].includes(new Date(`${day}T00:00:00Z`).getUTCDay()),
  },
};
