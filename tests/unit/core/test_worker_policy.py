"""Decisions E and F, with a fake clock (plain numbers of seconds)."""

from readaloud.core.worker.gaming import GamingMode, VramAccount
from readaloud.core.worker.lifecycle import EngineLifecycle, EngineState


def test_engine_starts_when_work_arrives_sleeps_then_stops_when_idle():
    lc = EngineLifecycle(sleep_after_s=300, stop_after_s=1800)
    assert lc.decide(0, want=False, busy=False) is None            # nothing to do, nothing started
    assert lc.decide(10, want=True, busy=False) == "start"
    lc.starting(10)
    assert lc.decide(20, want=True, busy=False) is None            # still loading
    lc.started(70)
    assert lc.decide(100, want=True, busy=True) is None             # last request finishes at 100
    assert lc.decide(100, want=False, busy=False) is None          # just finished
    assert lc.decide(100 + 299, want=False, busy=False) is None
    assert lc.decide(100 + 300, want=False, busy=False) == "sleep"
    lc.slept()
    assert lc.decide(100 + 600, want=True, busy=False) == "wake"   # work again: wake, don't restart
    lc.woke(700)
    lc.decide(710, want=False, busy=True)
    assert lc.decide(710 + 300, want=False, busy=False) == "sleep"
    lc.slept()
    assert lc.decide(710 + 1799, want=False, busy=False) is None
    assert lc.decide(710 + 1800, want=False, busy=False) == "stop"
    lc.stopped()
    assert lc.state is EngineState.STOPPED


def test_pause_lets_in_flight_work_finish_then_sleeps():
    lc = EngineLifecycle()
    lc.started(0)
    assert lc.decide(5, want=True, busy=True, paused=True) is None   # in flight: let it finish
    assert lc.decide(9, want=True, busy=False, paused=True) == "sleep"
    lc.slept()
    assert lc.decide(20, want=True, busy=False, paused=True) is None  # stays asleep while paused
    assert lc.decide(30, want=True, busy=False, paused=False) == "wake"


def test_gaming_auto_pause_and_hold_before_resume():
    g = GamingMode(threshold_mb=6000, resume_after_s=300)
    assert g.observe(0, 1000) is False
    assert g.observe(10, 9000) is True and "9000" in g.reason        # a game took 9 GB
    assert g.observe(20, 2000) is True                                # dropped: hold starts
    assert g.observe(200, 7000) is True                               # back up: hold resets
    assert g.observe(210, 1500) is True
    assert g.observe(509, 1500) is True
    assert g.observe(510, 1500) is False                              # 300 s below: resume


def test_manual_toggle_overrides_auto_and_can_hand_back():
    g = GamingMode()
    g.set_manual(True)
    assert g.observe(0, 0) is True and g.reason == "manual"
    g.set_manual(False)
    assert g.observe(1, 20000) is False                               # manual off wins
    g.set_manual(None)
    assert g.observe(2, 20000) is True                                # auto again


def test_readings_during_our_own_transitions_are_ignored():
    g = GamingMode(threshold_mb=6000)
    g.settle(until=60)
    assert g.observe(30, 19000) is False                              # vLLM loading, not a game
    assert g.observe(61, 19000) is True


def test_others_is_device_use_minus_baseline_minus_own():
    acct = VramAccount()
    acct.start(2800)                                # desktop apps
    assert acct.others(2800) == 0
    acct.measure_transition(2800, 22100)            # vLLM started: +19.3 GB is ours
    assert acct.others(22100) == 0
    assert acct.others(31000) == 8900               # a game arrived on top
    acct.measure_transition(22100, 4000)            # vLLM slept: ~1.2 GB left of ours
    assert round(acct.own_mb) == 1200
    assert acct.others(13000) == 9000


def test_baseline_only_goes_down_so_a_game_cannot_hide_in_it():
    acct = VramAccount()
    acct.start(2800)
    acct.nothing_loaded(11800)                      # unloaded while a 9 GB game runs
    assert acct.baseline_mb == 2800 and acct.others(11800) == 9000
    acct.nothing_loaded(2500)                       # a browser closed
    assert acct.baseline_mb == 2500


def test_settle_window_can_be_shortened_after_a_transition():
    g = GamingMode(threshold_mb=6000)
    g.settle(until=900)                              # vLLM starting: could take up to 15 min
    g.settle(until=70)                               # it was ready at 65 s
    assert g.observe(71, 9000) is True
