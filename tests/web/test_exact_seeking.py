"""A real chapter's kind of MP3 (long, with a changing bitrate): after a seek, the browser plays the moment it says it does.
The sound says what time it is: its pitch rises by 10 Hz every second."""

import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi import Request
from fastapi.routing import APIRoute

from readaloud.adapters.audio.mp3_in_mp4 import Mp3InMp4
from readaloud.apps.server.seekable_audio import SeekableFiles

from .made_up import Server

pytest.importorskip("playwright.sync_api")
np = pytest.importorskip("numpy")
RATE, SECONDS = 24000, 420
HEARD = """async ([url, times]) => {
  const audio = new Audio(url), out = [];
  const sound = new AudioContext({ sampleRate: 24000 }), ear = sound.createAnalyser();
  ear.fftSize = 8192; ear.smoothingTimeConstant = 0;
  sound.createMediaElementSource(audio).connect(ear);
  const mute = sound.createGain(); mute.gain.value = 0; ear.connect(mute); mute.connect(sound.destination);
  await audio.play();
  for (const t of times) {
    audio.currentTime = t;
    await new Promise((done) => audio.addEventListener("seeked", done, { once: true }));
    await new Promise((done) => setTimeout(done, 900));
    const loud = new Float32Array(4096); ear.getFloatFrequencyData(loud);
    let best = 0; loud.forEach((x, i) => { if (x > loud[best]) best = i; });
    out.push((best * 24000 / 8192 - 500) / 10 - audio.currentTime);
  }
  audio.pause(); await sound.close();
  return out;
}"""


@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")
def test_after_a_seek_the_sound_is_where_the_player_says(page, site, site_app, tmp_path):
    second = np.arange(RATE * SECONDS) // RATE
    phase = 2 * np.pi * np.cumsum(500 + 10 * second) / RATE
    noise = np.random.default_rng(1).standard_normal(len(phase)) * np.where(second % 150 > 90, 0.08, 0)      # costs bits
    mp3 = tmp_path / "a.mp3"
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-f", "s16le", "-ar", str(RATE), "-ac", "1", "-i", "-", "-qscale:a", "2", str(mp3)],
                   input=((0.5 * np.sin(phase) + noise).clip(-1, 1) * 32000).astype("<i2").tobytes(), check=True)
    files = SeekableFiles(Mp3InMp4())

    def exact(http: Request):
        return files.response(http, Path(mp3))
    site_app.router.routes.insert(0, APIRoute("/exact.mp4", exact))
    page.goto(site)
    off = page.evaluate(HEARD, ["/exact.mp4", [40, 130, 222, 305, 398, 77]])
    assert max(map(abs, off)) < 1.2, off


def test_a_browser_that_cant_play_the_exact_one_gets_the_mp3(page, site):
    server = Server(page)
    was = server.answer

    def with_exact(route):
        if route.request.url.endswith("/broken.mp4"):
            return route.fulfill(body=b"not sound", content_type="audio/mp4")
        return was(route)
    page.unroute_all()
    page.route("**/api/**", with_exact)
    page.add_init_script("""const real = window.fetch; window.fetch = async (...a) => { const r = await real(...a);
      if (!/sections/.test(String(a[0]?.url ?? a[0]))) return r;
      const text = (await r.text()).replaceAll('"audio_url":', '"seekable_url": "/api/broken.mp4", "audio_url":');
      return new Response(text, { status: r.status, headers: r.headers }); };""")
    page.goto(f"{site}/#/read")
    page.get_by_role("button", name="Play").first.click()
    page.wait_for_function("import('/js/player/player.js').then((m) => m.player.playing && m.player.position > 848)")
