/** Do something on the server and say how it went. */
import { toast } from "./parts/toast.js";

const WORDS = { unreachable: "Can’t reach the server", login: "The server doesn’t know who you are" };

export const explain = (error) => WORDS[error.kind] ?? (error.detail ? `That didn’t work: ${error.detail}` : "That didn’t work");

/** Resolves to true when it worked. `done` is the message, or a function that gets the answer. */
export async function act(promise, done) {
  try {
    const answer = await promise;
    if (typeof done === "function") done(answer);
    else if (done) toast(done);
    return true;
  } catch (error) {
    if (!error.kind) console.error(error);
    toast(explain(error));
    return false;
  }
}
