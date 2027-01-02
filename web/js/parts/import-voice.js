/** Importing a voice: the file that the voice workbench saved, and a name for it. */
import { explain } from "../actions.js";
import * as api from "../api.js";
import { h } from "../dom.js";
import { button } from "./buttons.js";
import { icon } from "./icons.js";
import { sheet } from "./sheet.js";
import { toast } from "./toast.js";

const NOTHING = "Choose the voice’s file";
const MOST_BYTES = 100_000;

/** "my_voice" -> "My voice" */
const nicer = (name) => { const words = name.replace(/[_-]+/g, " ").trim(); return words.charAt(0).toUpperCase() + words.slice(1); };

async function read(file) {
  if (file.size > MOST_BYTES) return null;
  try {
    const found = JSON.parse(await file.text());
    return found?.source ? found : null;
  } catch { return null; }
}

/** `done` is called when there is a new voice. */
export function importVoice(done) {
  let voice = null;
  let suggested = "";
  let busy = false;
  const chosen = h("span", {}, NOTHING);
  const wrong = h("p", { class: "wrong", role: "alert", hidden: true });
  const say = (text) => { wrong.textContent = text; wrong.hidden = !text; };
  const input = h("input", { type: "file", accept: ".json,application/json", "aria-label": "Voice file", onchange: async () => {
    const file = input.files[0];
    chosen.textContent = file?.name ?? NOTHING;
    const found = file ? await read(file) : null;
    if (file !== input.files[0]) return; // another one was chosen meanwhile
    voice = found;
    say(file && !voice ? "This isn’t a voice from the workbench." : "");
    if (voice && name.value.trim() === suggested) name.value = suggested = nicer(file.name.replace(/\.json$/i, ""));
    check();
  } });
  const name = h("input", { maxlength: 60, autocomplete: "off", oninput: () => { say(""); ask(false); check(); } });
  const go = h("button", { class: "btn main" }, "Import");
  let replace = false;
  const ask = (again) => { replace = again; go.textContent = again ? "Replace it" : "Import"; };
  const check = () => { go.disabled = busy || !voice || !name.value.trim(); };

  const close = sheet("Import voice", h("form", { class: "ask", onsubmit: async (e) => {
    e.preventDefault();
    busy = true;
    check();
    try {
      const { name: called, left_out: leftOut } = await api.importVoice(name.value.trim(), voice, replace);
      close();
      done();
      if (leftOut.length) leftOutSheet(called, leftOut);
      else toast(`${called} is imported. Its sample comes next.`);
    } catch (error) {
      if (error.status === 409) {
        say(`There is already a voice called ${name.value.trim()}. Replace it, or choose another name. Books it has narrated keep the earlier version.`);
        ask(true);
      } else say(explain(error));
    }
    busy = false;
    check();
  } },
  h("label", { class: "drop" }, input, icon("voice", 26), chosen),
  h("p", { class: "muted hint" }, "In CALVIN’s voice workbench, “Save as…” writes it to config/voice/presets in CALVIN’s folder."),
  h("label", {}, "Name", name), wrong, go));
  check();
}

function leftOutSheet(name, things) {
  const close = sheet(`${name} is imported`,
    h("p", {}, "This part of the file isn’t used here:"), h("ul", {}, things.map((t) => h("li", {}, t))),
    button("OK", { main: true, onclick: () => close() }));
}
