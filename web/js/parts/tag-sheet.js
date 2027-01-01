/** A book's tags: those in the catalog, which everybody sees and can change, and the person's own. A tap takes effect at once. */
import { act } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { pill } from "./buttons.js";
import { sheet } from "./sheet.js";

export function tagSheet(b) {
  const hidden = b.visibility === "private";
  const shared = tagGroup("In the catalog", hidden ? "Only you see these while the book is private. Everybody does once you share it." : "Everybody sees these and can change them.", "New tag for everybody", b.catalog_tags,
    (change) => act(api.changeCatalogTags(b.work_id, change), (answer) => { b.catalog_tags = answer.catalog_tags; }), () => b.catalog_tags);
  // The server replaces all of somebody's own tags at once.
  const own = tagGroup("Only yours", "Nobody else sees these.", "New tag of your own", b.tags,
    ({ add = [], remove = [] }) => act(api.setTags(b.work_id, [...b.tags.filter((t) => !remove.includes(t)), ...add]), (entry) => { b.tags = entry.tags; }), () => b.tags);
  api.catalogTags().then((tags) => shared.offer(tags.filter((t) => t.shared).map((t) => t.tag)), () => {});
  api.shelf().then((books) => own.offer(books.flatMap((x) => x.tags)), () => {});
  sheet("Tags", (!hidden || b.catalog_tags.length > 0) && shared.element,
    b.on_shelf ? own.element : h("p", { class: "muted" }, "Once the book is on your shelf, you can also give it tags only you see."));
}

/** `save({add, remove})` sends one change; `now()` gives the tags after it. */
function tagGroup(name, about, label, tags, save, now) {
  const known = new Set(tags);
  const pills = h("div", { class: "choices start" });
  const input = h("input", { "aria-label": label, placeholder: "New tag", maxlength: 40 });
  let last = Promise.resolve(); // one at a time, each starting from what the last one left
  const set = (change) => { last = last.then(() => save(change())).then(show); };
  const show = () => {
    now().forEach((t) => known.add(t));
    const at = [...pills.children].indexOf(document.activeElement);
    pills.replaceChildren(...[...known].sort((x, y) => x.localeCompare(y)).map((t) =>
      pill(t, now().includes(t), () => set(() => (now().includes(t) ? { remove: [t] } : { add: [t] })))));
    pills.children[at]?.focus();
  };
  show();
  return {
    element: h("section", { class: "tag-group", "aria-label": name }, h("h3", {}, name), h("p", { class: "muted" }, about), pills, h("form", {
      class: "add-tag",
      onsubmit: (e) => { e.preventDefault(); const tag = input.value; if (tag.trim()) set(() => ({ add: [tag] })); input.value = ""; },
    }, input, h("button", { class: "btn" }, "Add"))),
    offer: (more) => { more.forEach((t) => known.add(t)); show(); },
  };
}
