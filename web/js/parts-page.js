/** Every shared part on one page (/parts.html), to check them together in light and dark. */
import { h } from "./dom.js";
import { ApiError } from "./api.js";
import { button, iconButton, pill } from "./parts/buttons.js";
import { cover } from "./parts/cover.js";
import { notice, problem } from "./parts/notice.js";
import { menu } from "./parts/sheet.js";
import { tabs } from "./parts/tabs.js";
import { toast } from "./parts/toast.js";
import { apply, choose } from "./theme.js";

const row = (title, ...content) => h("section", { style: { "margin-bottom": "32px" } },
  h("h2", { style: { "margin-bottom": "12px" } }, title),
  h("div", { style: { display: "flex", "flex-wrap": "wrap", gap: "12px", "align-items": "center" } }, ...content));

const book = (work_id, title, original_title) => ({ work_id, title, original_title, source_lang: original_title ? "zh" : "en" });
const nothing = () => {};

apply();
document.getElementById("app").append(
  h("main", { class: "screen" },
    row("Theme", pill("Light", false, () => choose("light")), pill("Dark", false, () => choose("dark")), pill("Phone’s setting", false, () => choose(null))),
    row("Buttons", button("Resume", { main: true, icon: "play" }), button("Add a fix", { icon: "add" }), iconButton("search", "Search", nothing),
      pill("On", true, nothing), pill("Off", false, nothing)),
    row("Covers", cover(book("a", "Investiture of the Gods", "封神演義"), 102), cover(book("b", "On Liberty"), 102),
      cover(book("c", "Long title", "二十年目睹之怪現狀"), 102), cover(book("d", "Journey to the West", "西遊記"), 52)),
    row("Sheet and message",
      button("Open a menu", { onclick: () => menu("Chapter 12", [{ name: "Play", go: nothing }, { name: "Add a note", go: nothing }, { name: "Remove", go: nothing, danger: true }]) }),
      button("Show a message", { onclick: () => toast("Removed. Your place is saved.", { name: "Undo", go: nothing }) })),
    row("Nothing to show", notice("Nothing here yet", "Pick something from the catalog.")),
    ...["unreachable", "login", "server"].map((kind) => row(`Problem: ${kind}`, problem(new ApiError(kind), nothing)))),
  tabs("shelf"));
