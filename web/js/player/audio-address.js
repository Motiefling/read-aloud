/** Where a chapter's sound comes from. In a long MP3 browsers land seconds beside the place they were asked for, and
 *  say they are there; the same sound as an MP4 is exact (DESIGN_LOG D37). Browsers that can't play that get the MP3. */
let exact = new Audio().canPlayType('audio/mp4; codecs="mp4a.69"') || new Audio().canPlayType('audio/mp4; codecs="mp3"');

export const audioAddress = (render) => (exact && render.seekable_url) || render.audio_url;

/** After an error: whether this address was the MP4 of the chapter, so the MP3 is worth a try. From then on it is used for all. */
export function tryPlainAudio(render, address) {
  if (!exact || !render.seekable_url || !address.endsWith(render.seekable_url)) return false;
  exact = "";
  return true;
}
