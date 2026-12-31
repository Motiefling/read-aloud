/** The controls on the lock screen, in the notification and on headphones. */

export function connect(player) {
  const session = navigator.mediaSession;
  if (!session) return;
  // Phones reliably show the track buttons, so those skip 15 seconds, as in the app before this one.
  // Chapters change by themselves, or in the player.
  const actions = {
    play: () => player.play(),
    pause: () => player.pause(),
    stop: () => player.pause(),
    previoustrack: () => player.skip(-1),
    nexttrack: () => player.skip(1),
    seekbackward: () => player.skip(-1),
    seekforward: () => player.skip(1),
    seekto: (e) => player.seek(e.seekTime),
  };
  for (const [name, go] of Object.entries(actions)) {
    try { session.setActionHandler(name, go); } catch { /* this browser doesn't have that button */ }
  }
  player.addEventListener("change", () => {
    if (!player.section) { session.metadata = null; session.playbackState = "none"; return; }
    session.metadata = new MediaMetadata({
      title: player.title, artist: player.book.title,
      artwork: player.book.cover_url ? [{ src: player.book.cover_url }] : [],
    });
    session.playbackState = player.playing ? "playing" : "paused";
  });
  player.addEventListener("time", () => {
    if (!player.duration) return;
    session.setPositionState?.({ duration: player.duration, playbackRate: player.speed, position: Math.min(player.position, player.duration) });
  });
}
