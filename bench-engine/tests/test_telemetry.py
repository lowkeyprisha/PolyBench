import pytest
from benchengine.telemetry import (
    Telemetry, _container_rates, _engine_rates, _mongo_sample, parse_container_stats, parse_docker_time, parse_io_stat,
)
from polybench_common.settings import load_settings

S = 1_000_000_000


def docker_stats(t: str, cpu_ns: int, periods: int, throttled: int, rbytes: int, wbytes: int) -> dict:
    """The shape of a Docker Engine stats frame on a cgroup v2 host."""
    return {
        "read": t, "preread": "2026-12-18T10:00:00Z",
        "pids_stats": {"current": 41, "limit": 4096},
        "blkio_stats": {
            "io_service_bytes_recursive": [{"major": 8, "minor": 0, "op": "read", "value": rbytes},
                                           {"major": 8, "minor": 0, "op": "write", "value": wbytes}],
            "io_serviced_recursive": None,
        },
        "cpu_stats": {"cpu_usage": {"total_usage": cpu_ns, "usage_in_kernelmode": 0, "usage_in_usermode": 0},
                      "system_cpu_usage": 0, "online_cpus": 8,
                      "throttling_data": {"periods": periods, "throttled_periods": throttled, "throttled_time": 0}},
        "memory_stats": {"usage": 3_000_000_000, "limit": 4_294_967_296,
                         "stats": {"anon": 1_200_000_000, "file": 1_500_000_000, "inactive_file": 500_000_000}},
    }


def test_docker_time_parsing():
    assert parse_docker_time("2026-12-18T10:15:30.123456789Z") == 1797588930123456789
    assert parse_docker_time("2026-12-18T10:15:30Z") == 1797588930 * S
    assert parse_docker_time("2026-12-18T11:15:30.5+01:00") == 1797588930 * S + 500_000_000
    assert parse_docker_time("0001-01-01T00:00:00Z") is None and parse_docker_time(None) is None


def test_container_rates_from_two_frames():
    a = parse_container_stats(docker_stats("2026-12-18T10:00:01.000000000Z", 10 * S, 100, 0, 1000, 5000))
    b = parse_container_stats(docker_stats("2026-12-18T10:00:02.000000000Z", 11_500_000_000, 110, 4, 9192, 70536))
    a["mono_ns"], b["mono_ns"] = 0, S
    assert b["mem_rss"] == 1_200_000_000 and b["io_read_ops"] is None and b["pids"] == 41
    r = _container_rates(a, b)
    assert r["cpu_cores"] == pytest.approx(1.5) and r["cpu_percent"] == pytest.approx(150.0)
    assert r["cpu_throttled_ratio"] == pytest.approx(0.4)
    assert r["mem_rss_bytes"] == 1_200_000_000
    assert r["mem_usage_bytes"] == 2_500_000_000            # usage minus reclaimable inactive file pages
    assert r["mem_page_cache_bytes"] == 1_500_000_000
    assert r["read_bytes_per_s"] == pytest.approx(8192) and r["write_bytes_per_s"] == pytest.approx(65536)
    assert "read_iops" not in r                                # cgroup v2: IOPS come from io.stat


def test_io_stat_sums_devices():
    text = ("259:0 rbytes=4096 wbytes=8192 rios=1 wios=2 dbytes=0 dios=0\n"
            "8:16 rbytes=1000 wbytes=0 rios=3 wios=0 dbytes=0 dios=0\n")
    assert parse_io_stat(text) == {"rbytes": 5096, "wbytes": 8192, "rios": 4, "wios": 2}


@pytest.mark.parametrize("engine, a, b, requests, misses", [
    ("postgres", {"blks_hit": 900, "blks_read": 100, "xact_commit": 10, "numbackends": 17},
     {"blks_hit": 1890, "blks_read": 110, "xact_commit": 510, "numbackends": 17}, 1000, 10),
    ("mysql", {"Innodb_buffer_pool_read_requests": 5000, "Innodb_buffer_pool_reads": 7, "Com_commit": 1},
     {"Innodb_buffer_pool_read_requests": 7000, "Innodb_buffer_pool_reads": 27, "Com_commit": 501}, 2000, 20),
])
def test_engine_counter_rates(engine, a, b, requests, misses):
    a["mono_ns"], b["mono_ns"] = 0, 2 * S
    r = _engine_rates(engine, a, b)
    assert r["_cache_requests"] == requests and r["_cache_misses"] == misses
    assert r["commits_per_s"] == pytest.approx(250.0)


def test_mongo_server_status_mapping():
    status = {"wiredTiger": {"cache": {"pages requested from the cache": 10_000, "pages read into cache": 25,
                                       "bytes currently in the cache": 123},
                             "log": {"log bytes written": 4096}},
              "transactions": {"totalCommitted": 7, "totalAborted": 1},
              "metrics": {"document": {"returned": 50, "inserted": 3, "updated": 4}},
              "connections": {"current": 70}}
    s = _mongo_sample(status)
    assert s["pages_requested"] == 10_000 and s["txn_committed"] == 7 and s["connections"] == 70
    s2 = dict(s, pages_requested=12_000, pages_read_into_cache=45, doc_inserted=13, mono_ns=S)
    s["mono_ns"] = 0
    r = _engine_rates("mongo", s, s2)
    assert r["_cache_requests"] == 2000 and r["_cache_misses"] == 20
    assert r["rows_written_per_s"] == pytest.approx(10) and r["cache_bytes"] == 123


def test_timeline_buckets_and_hit_ratio(monkeypatch, tmp_path):
    monkeypatch.setenv("PB_RESULTS_DIR", str(tmp_path))
    tel = Telemetry("postgres", load_settings(), container=None)
    eng = tel.source("engine")
    t0 = 10 * S
    for i in range(5):    # one sample per second, 0.5 s into each second
        eng.samples.append({"mono_ns": t0 + i * S + S // 2, "blks_hit": 1000 * i, "blks_read": 10 * i,
                            "xact_commit": 100 * i, "numbackends": 5})
    rows = tel.timeline(t0, 5)
    assert rows[0] == {}                                          # no interval ends in second 0
    assert rows[1]["cache_requests"] == 1010 and rows[1]["cache_misses"] == 10
    assert rows[1]["cache_hit_ratio"] == pytest.approx(1 - 10 / 1010)
    assert rows[4]["commits_per_s"] == pytest.approx(100.0) and rows[4]["connections"] == 5
    assert tel.sources() == {"engine": {"samples": 5, "error": None}}
    tel.stop()                                                    # never started: must not raise
