/** Every call to the server goes through here (docs/api/v2.md).
 *  A few things /api/v2 can't do yet use the current app's API; they are grouped at the end. */

const V2 = "/api/v2";
const OLD = "/api";
const id = encodeURIComponent;

/** `kind` is what a screen needs to know to say the right thing:
 *  "unreachable" (no answer), "login" (Tailscale sent no name) or "server" (it answered with an error). */
export class ApiError extends Error {
  constructor(kind, detail = "", status = 0) {
    super(detail || kind);
    Object.assign(this, { kind, detail, status });
  }
}

async function call(url, method = "GET", body, options = {}) {
  let res;
  try {
    res = await fetch(url, {
      method,
      headers: { Accept: "application/json", ...(body && { "Content-Type": "application/json" }) },
      body: body && JSON.stringify(body),
      ...options,
    });
  } catch {
    throw new ApiError("unreachable");
  }
  if (res.status === 204) return null;
  if (res.ok) return res.json();
  if ([502, 503, 504].includes(res.status)) throw new ApiError("unreachable", "", res.status);
  const answer = await res.json().catch(() => ({}));
  const detail = typeof answer.detail === "string" ? answer.detail : "";
  throw new ApiError(res.status === 401 ? "login" : "server", detail, res.status);
}

const PAGE = 500; // the most /catalog allows

/** Every catalog item on the caller's shelf, however many pages that takes. */
async function shelfWorks() {
  const works = [];
  for (;;) {
    const page = await call(`${V2}/catalog?in_library=true&offset=${works.length}&limit=${PAGE}`);
    works.push(...page.works);
    if (!page.works.length || works.length >= page.total) return works;
  }
}

/** The caller's books: the entry (progress, tags) joined with its work (original title, language). */
export async function shelf() {
  const [entries, works] = await Promise.all([call(`${V2}/library`), shelfWorks()]);
  const byId = new Map(works.map((w) => [w.id, w]));
  return entries.map((entry) => ({ ...byId.get(entry.work_id), ...entry, on_shelf: true }));
}

/** One book in the same shape as shelf() gives, on the shelf or not. */
export async function book(workId) {
  const [found, entries] = await Promise.all([work(workId), call(`${V2}/library`)]);
  const entry = entries.find((e) => e.work_id === workId);
  return { work_id: workId, tags: [], progress: null, ...found, ...entry, on_shelf: Boolean(entry) };
}

export const work = (workId) => call(`${V2}/works/${id(workId)}`);
export const section = (sectionId) => call(`${V2}/sections/${id(sectionId)}`);
export const sections = (workId, offset, limit) => call(`${V2}/works/${id(workId)}/sections?offset=${offset}&limit=${limit}`);

export const addToShelf = (workId) => call(`${V2}/library/${id(workId)}`, "PUT");
export const removeFromShelf = (workId) => call(`${V2}/library/${id(workId)}`, "DELETE");
export const setTags = (workId, tags) => call(`${V2}/library/${id(workId)}/tags`, "PUT", { tags });
export const markReadThrough = (workId, ordinal) => call(`${V2}/library/${id(workId)}/listened-through`, "POST", { ordinal });

/** `keepalive` lets the last save finish while the page is closing. */
export const saveProgress = (workId, progress) =>
  call(`${V2}/library/${id(workId)}/progress`, "PUT", progress, { keepalive: true });

/** Why a chapter's audio didn't load: "unreachable", or "storage" when the server is up but the file isn't there. */
export async function audioProblem(url) {
  try {
    const res = await fetch(url, { headers: { Range: "bytes=0-0" } });
    return [502, 503, 504].includes(res.status) ? "unreachable" : res.ok ? null : "storage";
  } catch {
    return "unreachable";
  }
}

// ---- The current app's API, until /api/v2 has these ----

/** Settings and read marks: {settings, listened: {workId: [chapter numbers]}}. */
export const me = () => call(`${OLD}/me`);
export const setRead = (workId, number, read) => call(`${OLD}/me/listened/${id(workId)}/${number}`, read ? "PUT" : "DELETE");
export const saveSetting = (key, value) => call(`${OLD}/me/settings/${key}`, "PUT", { value });

export const renameBook = (workId, title) => call(`${OLD}/novels/${id(workId)}`, "PATCH", { title });
export const renameChapter = (workId, number, title) => call(`${OLD}/novels/${id(workId)}/chapters/${number}`, "PATCH", { title });
export const redo = (workId, number) => call(`${OLD}/novels/${id(workId)}/chapters/${number}/retry`, "POST");
export const narrateAgain = (workId, number) => call(`${OLD}/novels/${id(workId)}/chapters/${number}/reprocess-tts`, "POST");
export const getMoreChapters = (workId, count) => call(`${OLD}/novels/${id(workId)}/add-chapters`, "POST", { max_chapters: count });

/** Asks the site for new chapters and waits for the answer, for up to a minute. */
export async function hasNewChapters(workId) {
  const { job_id: job } = await call(`${OLD}/novels/${id(workId)}/check-updates`, "POST");
  for (let tries = 0; tries < 30; tries++) {
    await new Promise((done) => setTimeout(done, 2000));
    const { status, current_step: step, error_message: why } = await call(`${OLD}/jobs/${id(job)}`);
    if (status === "completed") return step === "New chapters available";
    if (status === "failed") throw new ApiError("server", why ?? "");
  }
  throw new ApiError("server", "the site took too long to answer");
}
