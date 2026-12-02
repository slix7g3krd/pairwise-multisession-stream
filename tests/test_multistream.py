import pytest
import ai.multistream as mod

CASES = [
    ("mss_stream_isolate", (1,)),
    ("mss_limit_visible", (1,)),
    ("mss_stop_targeted", (1,)),
    ("mss_draft_per_session", (1,)),
    ("mss_delta_merge", (1,)),
    ("mss_replay_dedupe", (1,)),
    ("load_multistream", (1,)),
    ("build_multistream", (1,)),
    ("render_multistream", (1,)),
    ("validate_multistream", (1,)),
    ("metrics_multistream", (1,)),
    ("audit_multistream", (1,)),
    ("fallback_multistream", (1,)),
    ("determinism_multistream", (1,)),
    ("replay_multistream", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
