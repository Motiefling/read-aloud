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
  const file = body instanceof Blob;
  let res;
  try {
    res = await fetch(url, {
      method,
      headers: { Accept: "application/json", ...(body && { "Content-Type": file ? "application/octet-stream" : "application/json" }) },
      body: file ? body : body && JSON.stringify(body),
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

/** The caller's books, with their progress and tags. */
export async function shelf() {
  return (await call(`${V2}/library`)).map((entry) => ({ ...entry, on_shelf: true }));
}

/** One book in the same shape as shelf() gives, on the shelf or not. */
export async function book(workId) {
  const { entry, ...found } = await work(workId);
  return { work_id: workId, tags: [], catalog_tags: [], progress: null, ...found, ...entry, on_shelf: Boolean(entry) };
}

export const work = (workId) => call(`${V2}/works/${id(workId)}`);
export const section = (sectionId) => call(`${V2}/sections/${id(sectionId)}`);
/** {timed, narrated_at, narrating, lang, paragraphs: [{block_id, sentences: [{text, start_s, end_s}]}]} */
export const sectionText = (sectionId) => call(`${V2}/sections/${id(sectionId)}/text`);
/** {may_be_empty, paragraphs: [{block_id, text, original}]}: the same text, to correct. */
export const paragraphs = (sectionId) => call(`${V2}/sections/${id(sectionId)}/paragraphs`);
/** `changes`: [{block_id, was, text}]. The chapter is narrated again. Resolves to {changed}. */
export const correct = (sectionId, changes) => call(`${V2}/sections/${id(sectionId)}/paragraphs`, "PUT", { changes });
/** `skipped`: false leaves out the chapters that were listed but never fetched. */
export const sections = (workId, offset, limit, skipped = true) =>
  call(`${V2}/works/${id(workId)}/sections?offset=${offset}&limit=${limit}${skipped ? "" : "&skipped=false"}`);

/** One page of the books the caller may see: {total, works}. `find`: pairs of q, tag, without (both can repeat) and sort. `book` parts want a work_id, so it gets one. */
export async function catalog(find, offset, limit = 60) {
  const page = await call(`${V2}/catalog?${new URLSearchParams([...find, ["offset", offset], ["limit", limit]])}`);
  return { ...page, works: page.works.map((w) => ({ ...w, work_id: w.id })) };
}

/** Catalog tags and the caller’s own, the most used first: [{tag, works, shared (somebody put it in the catalog)}]. */
export const catalogTags = () => call(`${V2}/catalog/tags`);
/** `change`: {add: [], remove: []}, for everybody. Resolves to {catalog_tags}. */
export const changeCatalogTags = (workId, change) => call(`${V2}/works/${id(workId)}/tags`, "PATCH", change);

/** The sites a book can be added from: [{site, aliases, starts_private}]. */
export const sites = () => call(`${V2}/sources`);
/** The files a book can be added from: {extensions, max_mb}. */
export const uploads = () => call(`${V2}/uploads`);
/** {title, pages (null: it has none), chapters: [{number, title, characters}], scan} of a file, which isn’t added. */
export const fileContents = (file) => call(`${V2}/uploads/contents?name=${id(file.name)}`, "POST", file);
/** `part`: {pages: "47-90"} or {chapters: "3, 5"}; nothing for all of it. Resolves to {workId, known}, like addByLink(),
 *  and scanPages if it is a scan, which has to be read first. */
export async function addFile(file, share, part = {}) {
  const { work_id: workId, known, scan_pages: scanPages } = await call(`${V2}/uploads?${new URLSearchParams({ name: file.name, share, ...part })}`, "POST", file);
  return { workId, known, scanPages };
}
export const setVisibility = (workId, visibility) => call(`${V2}/works/${id(workId)}/visibility`, "PUT", { visibility });
/** The voices a book is narrated in: {narrations, yours}, each {id, voice, name, earlier, ready, waiting, missing, missing_s, heard, in_use}. */
export const narrations = (workId) => call(`${V2}/works/${id(workId)}/narrations`);
/** null: one in the caller's own voice. */
export const askForNarration = (workId, narration) => call(`${V2}/works/${id(workId)}/narrations`, "POST", { id: narration });
export const stopNarration = (workId, narration) => call(`${V2}/works/${id(workId)}/narrations/${id(narration)}`, "DELETE");
/** The caller's place moves along to the same sentence. */
export const chooseNarration = (workId, narration) => call(`${V2}/library/${id(workId)}/narration`, "PUT", { id: narration });
/** How many chapters are kept ready ahead of the caller: {in_queue, paused, to_do, soon, for_others, ahead: {keep, paused, place, ready} or null, choices, usual}. */
export const ahead = (workId) => call(`${V2}/works/${id(workId)}/ahead`);
/** `chapters`: one of the choices, "whole", "none" (pause), or null to go on as before. It goes in the queue and on the shelf. */
export const setAhead = (workId, chapters) => call(`${V2}/works/${id(workId)}/ahead`, "PUT", { chapters });
export const getMoreReady = (workId) => call(`${V2}/works/${id(workId)}/ahead/more`, "POST");
/** Fetch skipped chapters after all: {chapters: "1-25, 40"}, {section_id}, or {} for all. Resolves to {count, hidden, asked}. */
export const getSkipped = (workId, which) => call(`${V2}/works/${id(workId)}/skipped`, "POST", which);
/** The 0-based place in sections() of the chapter people know by this number, or the first one after it. */
export const placeOf = async (workId, number, skipped) => (await call(`${V2}/works/${id(workId)}/place?number=${number}&skipped=${skipped}`)).offset;
/** What nameOf() needs, for chapters known by their stored number. */
export const chapterNames = (workId, numbers) => call(`${V2}/works/${id(workId)}/names?${numbers.map((n) => `number=${n}`).join("&")}`);
export const hideSkipped = (workId, hidden) => call(`${V2}/works/${id(workId)}/skipped`, "PUT", { hidden });
/** Chapters taken out of the caller's own copy, and those that look like an author's note: {removed, suggested}, each [{section_id, …}]. */
export const removed = (workId) => call(`${V2}/works/${id(workId)}/removed`);
/** `change`: {remove: [section ids], keep: [section ids] (put back, or don't suggest again)}. Resolves like removed(). */
export const changeRemoved = (workId, change) => call(`${V2}/works/${id(workId)}/removed`, "PATCH", change);
export const queue = () => call(`${V2}/queue`);
/** {state: working | idle | paused | offline | unknown, reason, last_seen_s} */
export const worker = () => call(`${V2}/worker`);

/** Keeps a link to a novel whose site can't be read. Resolves like addByLink(). */
export async function addBookmark(url, title) {
  const { work_id: workId, known } = await call(`${V2}/bookmarks`, "POST", { url, title });
  return { workId, known };
}
/** Fetch books that have no chapters, bookmarks above all. Resolves to {queued, unsupported}, both lists of ids. */
export const tryAgain = (workIds) => call(`${V2}/library/retry`, "POST", { work_ids: workIds });
export const addToShelf = (workId) => call(`${V2}/library/${id(workId)}`, "PUT");
export const removeFromShelf = (workId) => call(`${V2}/library/${id(workId)}`, "DELETE");
/** The person’s own tags on a book. */
export const setTags = (workId, tags) => call(`${V2}/library/${id(workId)}/tags`, "PUT", { tags });
export const markReadThrough = (workId, ordinal) => call(`${V2}/library/${id(workId)}/listened-through`, "POST", { ordinal });

export const progress = (workId) => call(`${V2}/library/${id(workId)}/progress`);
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

/** A book the catalog already has only goes on the shelf. A new one is also fetched and queued, and so is
 *  one whose chapters couldn't be fetched before. Asking again for one that is being fetched would start it over.
 *  `start`: the chapter number to begin at; the ones before it are only listed. `share`: for everybody, if books of its site start out private. Resolves to {workId, known}. */
export async function addByLink(url, chapters, { start, share = false } = {}) {
  try {
    const entry = await call(`${V2}/library`, "POST", { url });
    if (entry.sections || (await work(entry.work_id)).acquire_state !== "failed") return { workId: entry.work_id, known: true };
  } catch (error) {
    if (error.status !== 404) throw error;
  }
  const { novel_id: workId } = await call(`${OLD}/novels`, "POST", { url, max_chapters: chapters, start_number: start, share: share || undefined });
  return { workId, known: false };
}

export const enqueue = (workId) => call(`${OLD}/queue/${id(workId)}`, "POST");
export const dequeue = (workId) => call(`${OLD}/queue/${id(workId)}`, "DELETE");
export const pauseBook = (workId, paused) => call(`${OLD}/queue/${id(workId)}/${paused ? "pause" : "resume"}`, "PUT");
/** These go first, in this order; the rest of the queue follows as it was. */
export const putFirst = (workIds) => call(`${OLD}/queue/reorder`, "PUT", { novel_ids: workIds });

export const renameBook = (workId, title) => call(`${OLD}/novels/${id(workId)}`, "PATCH", { title });
export const renameChapter = (workId, number, title) => call(`${OLD}/novels/${id(workId)}/chapters/${number}`, "PATCH", { title });
export const redo = (workId, number) => call(`${OLD}/novels/${id(workId)}/chapters/${number}/retry`, "POST");
export const narrateAgain = (workId, number) => call(`${OLD}/novels/${id(workId)}/chapters/${number}/reprocess-tts`, "POST");
export const getMoreChapters = (workId, count) => call(`${OLD}/novels/${id(workId)}/add-chapters`, "POST", { max_chapters: count });

/** {current_voice, voices: [{id, name, accent, gender}]}, and for an added voice `about`, and `state`: ready, waiting (for its sample) or failed (`problem` says why). The current one is the caller's own. */
export const voices = () => call(`${OLD}/settings/voices`);
export const chooseVoice = (voice) => call(`${OLD}/settings/voices/select`, "PUT", { voice });
/** `file`: what is in the file the voice workbench saved. Resolves to {id, name, left_out}. 409: there is a voice of this name. */
export const importVoice = (name, file, replace) => call(`${V2}/voices`, "POST", { name, file, replace });
export const removeVoice = (voice) => call(`${V2}/voices/${id(voice)}`, "DELETE");
export const voicePreview = (voice) => `${OLD}/settings/voices/${id(voice)}/preview`;

/** "auto", "on" (translation and narration wait) or "off" (they never do). */
export const gaming = async () => (await call(`${OLD}/worker`)).gaming;
export const setGaming = (gaming) => call(`${OLD}/worker/gaming`, "PUT", { contract: "v1", gaming });

/** A note is {chapter_number (null: the whole book), title, body, shared}; changing one replaces all of it. */
export const notes = (workId) => call(`${OLD}/novels/${id(workId)}/notes`);
export const addNote = (workId, note) => call(`${OLD}/novels/${id(workId)}/notes`, "POST", note);
export const changeNote = (noteId, note) => call(`${OLD}/notes/${id(noteId)}`, "PUT", note);
export const deleteNote = (noteId) => call(`${OLD}/notes/${id(noteId)}`, "DELETE");

/** Word fixes: {find_text, replace_text, is_global}. `kind` is "pre" (before translating), "post"
 *  (before narrating) or "stop" (where translating stops: only a find_text). Without a book there are only the ones for every book; the old API still wants
 *  something where the book goes. */
const NO_BOOK = "every-book";
const stopPoint = ({ id: pointId, work_id: workId, text }) => ({ id: pointId, find_text: text, replace_text: "", is_global: workId === null });
const stopPoints = (rest = "", ...sent) => call(`${V2}/stop-points${rest}`, ...sent);
export const fixes = async (workId, kind) => (kind === "stop" ? (await stopPoints(workId ? `?work_id=${id(workId)}` : "")).map(stopPoint)
  : call(`${OLD}/novels/${id(workId ?? NO_BOOK)}/replacements/${kind}`));
export const addFix = async (workId, kind, fix) => (kind === "stop"
  ? stopPoint(await stopPoints("", "POST", { text: fix.find_text, work_id: fix.is_global ? null : workId }))
  : call(`${OLD}/novels/${id(workId ?? NO_BOOK)}/replacements/${kind}`, "POST", fix));
export const changeFix = async (kind, fixId, changes) => (kind === "stop"
  ? stopPoint(await stopPoints(`/${id(fixId)}`, "PATCH", { text: changes.find_text, every_work: changes.is_global }))
  : call(`${OLD}/replacements/${kind}/${id(fixId)}`, "PATCH", changes));
export const deleteFix = (kind, fixId) => (kind === "stop" ? stopPoints(`/${id(fixId)}`, "DELETE")
  : call(`${OLD}/replacements/${kind}/${id(fixId)}`, "DELETE"));
/** Words the model had to guess. */
export const guesses = (workId) => call(`${V2}/works/${id(workId)}/guesses`);
export const hideGuess = (workId, source, hidden) => call(`${V2}/works/${id(workId)}/guesses`, "PATCH", { source, hidden });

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
