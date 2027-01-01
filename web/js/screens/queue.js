/** The books being translated and narrated, in order, and whether the worker is on. Books with nothing to do, and paused
 *  ones, can stay for months, so they are folded away under the list. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { count } from "../format.js";
import { addSheet } from "../parts/add-sheet.js";
import { button, iconButton } from "../parts/buttons.js";
import { cover } from "../parts/cover.js";
import { dragHandle } from "../parts/drag-handle.js";
import { loading, notice, problem } from "../parts/notice.js";
import { toast } from "../parts/toast.js";
import { canPause, current, groups, more, moved, note, percent, status, stopped } from "../queue-model.js";

const EVERY_MS = 10_000;

export function queue({ signal }) {
  let items, worker, shown; // `shown` is what is on screen, to leave it alone when nothing changed
  let asked = 0;
  let busy = 0;
  let dragging = false; // the rows stay as they are while one is held
  let last = Promise.resolve();
  const unfolded = new Set(); // the folds that are open, to keep them so when the rows are drawn again
  const body = h("div", { class: "queue" }, loading("Loading the queue"));

  async function load() {
    const mine = ++asked;
    try {
      const answers = await Promise.all([api.queue(), api.worker().catch(() => null)]);
      if (mine !== asked || signal.aborted || dragging) return;
      [items, worker] = answers;
      draw();
    } catch (error) {
      if (mine !== asked || signal.aborted || dragging) return;
      shown = null;
      body.replaceChildren(problem(error, load));
    }
  }

  /** Runs one change, after the ones before it: each new order starts from the last. Answers asked for before it are out of date, so they are dropped. */
  async function change(start, done) {
    asked++;
    busy++;
    last = last.then(() => act(start(), done));
    const worked = await last;
    busy--;
    if (!busy && !signal.aborted) load();
    return worked;
  }

  function draw() {
    const now = JSON.stringify([items, status(worker), current(items, worker)?.work_id]);
    if (now === shown) return;
    shown = now;
    const focused = body.contains(document.activeElement) ? document.activeElement.dataset.key : undefined;
    const working = current(items, worker);
    const line = items.length || !["working", "idle"].includes(worker?.state) ? status(worker) : "";
    const { todo, resting, paused } = groups(items);
    body.replaceChildren(...[
      line && h("p", { role: "status" }, line),
      todo.length > 0 && h("ul", {}, todo.map((item, i) => row(item, i, todo, item === working))),
      resting.length > 0 && fold("resting", "Nothing to do right now", resting),
      paused.length > 0 && fold("paused", "Paused", paused),
      !items.length && notice("Nothing is waiting", "Add a book and it will show up here.",
        button("Add a book", { main: true, onclick: () => addSheet(load) })),
    ].filter(Boolean));
    if (focused) refocus(focused);
  }

  /** Keep the keyboard where it was. At the top "up" is off, so it lands on "down", and the other way round.
   *  A book that went into a closed fold takes it to that fold. */
  function refocus(key) {
    const same = body.querySelector(`[data-key="${CSS.escape(key)}"]`);
    const closed = same?.closest("details:not([open])");
    if (closed) { closed.querySelector("summary").focus(); return; }
    (same?.disabled ? same.parentElement.querySelector("button:not(:disabled)") : same)?.focus();
  }

  const key = (name, id) => ({ "data-key": `${name} ${id}` });

  function fold(name, title, books) {
    return h("details", {
      class: "fold",
      open: unfolded.has(name),
      ontoggle: (e) => { if (e.target.isConnected) unfolded[e.target.open ? "add" : "delete"](name); },
    }, h("summary", key("fold", name), h("span", { class: "name" }, title), h("span", { class: "muted" }, books.length === 1 ? "1 book" : `${count(books.length)} books`)),
    h("ul", {}, books.map((item) => h("li", {}, about(item, false, 40), h("div", { class: "tools" }, h("div", {}), words(item))))));
  }

  const about = (item, isCurrent, width, handle) => h("div", { class: "book" }, cover(item, width), h("div", { class: "about" },
    h("a", { href: `#/book/${encodeURIComponent(item.work_id)}`, ...key("title", item.work_id) }, h("h2", {}, item.title)),
    h("span", { class: "muted" }, note(item, isCurrent)),
    h("div", { class: "bar-track", "aria-hidden": "true" }, h("span", { style: { width: `${percent(item)}%` } }))), handle);

  /** "25 more", "Pause" and "Remove". */
  function words(item) {
    const id = item.work_id;
    const off = stopped(item);
    const pause = () => change(() => api.setAhead(id, off ? null : "none"), (now) => toast(off ? "Back in the queue"
      : now.for_others ? "Paused for you. Somebody else is still listening." : "Paused. You’ll find it at the bottom."));
    const remove = async () => {
      const before = items.slice(0, items.indexOf(item)).map((i) => i.work_id);
      if (await change(() => api.dequeue(id))) toast("Removed from the queue. Its chapters are kept.", { name: "Undo", go: () => change(() => putBack(item, before)) });
    };
    const n = more(item);
    return h("div", {},
      n > 0 && h("button", { class: "word", type: "button", "aria-label": `Get ${n} more chapters of ${item.title} ready`, onclick: () => change(() => api.getMoreReady(id), `${n} more are on their way`), ...key("more", id) }, `${n} more`),
      canPause(item) && h("button", { class: "word", type: "button", "aria-label": `${off ? "Continue" : "Pause"} ${item.title}`, onclick: pause, ...key("pause", id) }, off ? "Continue" : "Pause"),
      h("button", { class: "word", type: "button", "aria-label": `Remove ${item.title} from the queue`, onclick: remove, ...key("remove", id) }, "Remove"));
  }

  /** A book with something to do. `todo`: all of those, among which it can be moved. */
  function row(item, index, todo, isCurrent) {
    const id = item.work_id;
    const move = (to) => {
      const order = moved(todo, index, to);
      const first = order.slice(0, Math.max(index, to) + 1).map((i) => i.work_id); // those below stay as they are
      items = [...order, ...items.filter((i) => !todo.includes(i))];
      draw();
      change(() => api.putFirst(first));
    };
    const handle = () => dragHandle({
      start: () => { dragging = true; },
      end: (to) => {
        dragging = false;
        if (signal.aborted) return;
        if (to === undefined) load(); else move(to);
      },
    });
    return h("li", {}, about(item, isCurrent, 52, todo.length > 1 && handle()),
      h("div", { class: "tools" },
        h("div", {},
          iconButton("top", `Move ${item.title} to the top`, () => move(0), { disabled: index === 0, ...key("top", id) }),
          iconButton("up", `Move ${item.title} up`, () => move(index - 1), { disabled: index === 0, ...key("up", id) }),
          iconButton("down", `Move ${item.title} down`, () => move(index + 1), { disabled: index === todo.length - 1, ...key("down", id) })),
        words(item)));
  }

  const timer = setInterval(() => { if (!busy && !document.hidden) load(); }, EVERY_MS);
  document.addEventListener("visibilitychange", () => { if (!busy && !document.hidden) load(); }, { signal });
  signal.addEventListener("abort", () => clearInterval(timer));
  load();
  return h("main", { class: "screen queue" }, h("div", { class: "top" }, h("h1", {}, "Queue")), body);
}

/** The server adds at the end, so the old place is a second step. Books that left meanwhile can't be named. */
async function putBack(item, before) {
  await api.enqueue(item.work_id);
  if (item.paused) await api.pauseBook(item.work_id, true);
  const queued = new Set((await api.queue()).map((i) => i.work_id));
  await api.putFirst([...before.filter((id) => queued.has(id)), item.work_id]);
}
