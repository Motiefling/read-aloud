/** Every call to the server goes through here (docs/api/v2.md). */

const BASE = "/api/v2";

/** `kind` is what a screen needs to know to say the right thing:
 *  "unreachable" (no answer), "login" (Tailscale sent no name) or "server" (it answered with an error). */
export class ApiError extends Error {
  constructor(kind, detail = "", status = 0) {
    super(detail || kind);
    Object.assign(this, { kind, detail, status });
  }
}

async function get(path) {
  let res;
  try {
    res = await fetch(BASE + path, { headers: { Accept: "application/json" } });
  } catch {
    throw new ApiError("unreachable");
  }
  if (res.ok) return res.json();
  if ([502, 503, 504].includes(res.status)) throw new ApiError("unreachable", "", res.status);
  const body = await res.json().catch(() => ({}));
  const detail = typeof body.detail === "string" ? body.detail : "";
  throw new ApiError(res.status === 401 ? "login" : "server", detail, res.status);
}

const PAGE = 500; // the most /catalog allows

/** Every catalog item on the caller's shelf, however many pages that takes. */
async function shelfWorks() {
  const works = [];
  for (;;) {
    const page = await get(`/catalog?in_library=true&offset=${works.length}&limit=${PAGE}`);
    works.push(...page.works);
    if (!page.works.length || works.length >= page.total) return works;
  }
}

/** The caller's books: the entry (progress, tags) joined with its work (original title, language). */
export async function shelf() {
  const [entries, works] = await Promise.all([get("/library"), shelfWorks()]);
  const byId = new Map(works.map((w) => [w.id, w]));
  return entries.map((entry) => ({ ...byId.get(entry.work_id), ...entry }));
}

export const section = (id) => get(`/sections/${encodeURIComponent(id)}`);
