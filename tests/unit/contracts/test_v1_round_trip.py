"""Every v1 message survives serialize -> parse unchanged (step 2)."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from readaloud.base.models import VoicePreset
from readaloud.base.vocab import FailureKind
from readaloud.contracts import UnsupportedContract, check_version
from readaloud.contracts.v1 import (Ack, AlignmentSpan, Block, CallStats, EngineInfo, Heartbeat,
                                    Lease, LeaseBatch, LeaseRequest, RenderInput, RenderResult,
                                    SentenceRef, StageFailure, TranslateInput, TranslateResult,
                                    VoicePresetV1, WorkerCapabilities, parse_stage_result)

PRESET = VoicePresetV1.from_model(VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True))
WHEN = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

TRANSLATE_LEASE = Lease(
    lease_id="L1", job_id="J1", stage="translate", work_id="W", section_id="S", expires_at=WHEN,
    input=TranslateInput(source_lang="zh", target_lang="en",
                         blocks=[Block(id="s0001.b0001", text="第一段。"), Block(id="s0001.b0002", text="二")]),
    config={"model_profile": "qwen", "sampling": {"repetition_penalty": 1.15}}, config_hash="sha256:c",
)
RENDER_LEASE = Lease(
    lease_id="L2", job_id="J2", stage="render", work_id="W", section_id="S", expires_at=WHEN,
    input=RenderInput(sentences=[SentenceRef(block_id="s0001.b0001", index=0, text="Hi.")],
                      preset=PRESET, render_key=PRESET.to_model().hash),
    config_hash="sha256:r",
)

MESSAGES = [
    LeaseRequest(worker_id="test-worker", pool="translate", limit=8, wait_s=30,
                 capabilities=WorkerCapabilities(engine_id="vllm", supports_batching=True,
                                                 supports_token_block=True)),
    TRANSLATE_LEASE,
    RENDER_LEASE,
    LeaseBatch(leases=[TRANSLATE_LEASE, RENDER_LEASE], next_poll_s=0),
    Heartbeat(worker_id="test-worker", lease_ids=["L1", "L2"], progress={"L1": 0.5}),
    TranslateResult(lease_id="L1", blocks=[Block(id="s0001.b0001", text="First paragraph.")],
                    calls=CallStats(count=2, retries=1, tokens=300, seconds=1.5),
                    engine=EngineInfo(id="vllm", version="0.11"), warnings=["retried s0001.b0002"]),
    RenderResult(lease_id="L2", audio_key="audio/W/S/x.mp3", duration_s=61.5, bytes=4321,
                 alignment=[AlignmentSpan(block_id="s0001.b0001", start_s=0, end_s=1.25)]),
    StageFailure(lease_id="L1", kind=FailureKind.OOM, message="CUDA out of memory", detail={"gb": 31}),
    Ack(accepted=False, reason="lease expired", next_poll_s=5),
]


@pytest.mark.parametrize("msg", MESSAGES, ids=lambda m: type(m).__name__)
def test_round_trip(msg):
    text = msg.model_dump_json()
    again = type(msg).model_validate_json(text)
    assert again == msg
    assert again.contract == "v1"
    check_version(again.model_dump(mode="json"))


@pytest.mark.parametrize("msg", [m for m in MESSAGES if hasattr(m, "type")], ids=lambda m: type(m).__name__)
def test_stage_results_parse_through_the_union(msg):
    assert parse_stage_result(msg.model_dump(mode="json")) == msg


def test_lease_input_discriminates_on_type():
    data = RENDER_LEASE.model_dump(mode="json")
    assert isinstance(Lease.model_validate(data).input, RenderInput)


def test_unknown_contract_is_rejected_with_the_supported_list():
    with pytest.raises(UnsupportedContract) as e:
        check_version({"contract": "v2"})
    assert e.value.supported == ("v1",)
    with pytest.raises(UnsupportedContract):
        check_version({})


def test_unknown_fields_are_ignored_so_v1_can_grow():
    data = Ack(accepted=True).model_dump(mode="json") | {"new_optional_field": 1}
    assert Ack.model_validate(data) == Ack(accepted=True)


def test_limits():
    with pytest.raises(ValidationError):
        LeaseRequest(worker_id="w", pool="translate", wait_s=31)
    with pytest.raises(ValidationError):
        LeaseRequest(worker_id="w", pool="acquire")


def test_preset_converts_both_ways_with_the_same_hash():
    model = VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True)
    assert VoicePresetV1.from_model(model).to_model() == model


def test_a_server_from_before_the_glossary_sends_null():
    assert TranslateInput(source_lang="zh", target_lang="en", blocks=[], glossary=None).glossary == []
