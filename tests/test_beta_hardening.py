import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

from dagtab_agent.extractors import identifiers, principal
from dagtab_agent.extractors.strategies import containers


def test_gce_metadata_probe_bounds_blocking_dns_and_caches_miss():
    principal._reset_principal_cache()
    release_event = threading.Event()

    def slow_get(*args, **kwargs):
        release_event.wait(timeout=5.0)
        raise RuntimeError("dns hung")

    t0 = time.monotonic()
    try:
        with patch("requests.get", side_effect=slow_get) as mock_get:
            res1 = principal._probe_gce_metadata_email()
            elapsed = time.monotonic() - t0
            res2 = principal._probe_gce_metadata_email()
    finally:
        release_event.set()

    assert res1 is None
    assert res2 is None
    assert elapsed < 0.6
    assert mock_get.call_count == 1


def test_gce_metadata_probe_semaphore_exhaustion_does_not_poison_cache():
    principal._reset_principal_cache()
    exhausted_sem = threading.BoundedSemaphore(1)
    assert exhausted_sem.acquire(blocking=False)

    fake_resp = SimpleNamespace(status_code=200, text="svc@my-proj.iam.gserviceaccount.com")
    try:
        with patch.object(principal, "_METADATA_THREAD_SEMAPHORE", exhausted_sem):
            with patch("requests.get", return_value=fake_resp) as mock_get:
                res_exhausted = principal._probe_gce_metadata_email()
                assert res_exhausted is None
                assert mock_get.call_count == 0

            exhausted_sem.release()

            with patch("requests.get", return_value=fake_resp) as mock_get:
                res_after = principal._probe_gce_metadata_email()
                assert res_after == "svc@my-proj.iam.gserviceaccount.com"
                assert mock_get.call_count == 1
    finally:
        principal._reset_principal_cache()


def test_collect_fanout_job_ids_caps_inspected_items():
    items = [f"not_a_job_{i}" for i in range(600)] + ["job_after_cap_1234"]
    result = identifiers._collect_fanout_job_ids(items, identifiers._looks_like_job_id)
    assert result is None


def test_collect_attr_texts_bounds_per_attr_and_total_bytes():
    huge = "x" * 50_000 + " bigquery"
    task = SimpleNamespace(
        bash_command=huge,
        sql=huge,
        op_kwargs={f"k{i}": "v" * 2000 for i in range(200)},
    )
    texts = containers._collect_attr_texts(task, ("bash_command", "sql", "op_kwargs"))
    assert sum(len(t) for t in texts) <= containers._MAX_TOTAL_ATTR_BYTES
    assert all("bigquery" not in t for t in texts)
