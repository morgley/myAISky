"""KMA 호출 실패 시 자가 복구(캐시 폴백·오류 분류·재시도) 검증 스크립트.

단독 실행 (pytest 불필요, 프로젝트 루트에서):
    .venv/Scripts/python.exe tests/test_kma_healing.py            # 실 KMA 호출 포함
    .venv/Scripts/python.exe tests/test_kma_healing.py --no-live  # 모킹 테스트만

항상 임시 SQLite DB를 사용하며(운영 DB 미사용), 끝나면 삭제한다.
인증키·요청 URL은 출력하지 않는다.
"""

from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_tmpdir = tempfile.mkdtemp(prefix="myaisky_test_")
TEST_DB = Path(_tmpdir) / "heal_test.db"
os.environ["MYAISKY_DB"] = str(TEST_DB)  # backend.main 임포트 전에 지정

import requests  # noqa: E402

import backend.main as m  # noqa: E402

assert Path(m.DB_PATH).resolve() == TEST_DB.resolve(), "운영 DB를 사용하려 함 - 중단"

REAL_GET = requests.get
REAL_KEY = m.KMA_SERVICE_KEY
m.RETRY_DELAY_SECONDS = 0  # 테스트 속도


# ---------------------------------------------------------------------------
# 도우미
# ---------------------------------------------------------------------------
class FakeResp:
    def __init__(self, status: int, json_body=None, text: str = ""):
        self.status_code = status
        self._json = json_body
        self.text = text if json_body is None else str(json_body)

    def json(self):
        if self._json is None:
            raise ValueError("not json")
        return self._json


class FakeGet:
    """requests.get 대체. handler(operation) -> FakeResp 또는 예외."""

    def __init__(self, handler):
        self.handler = handler
        self.calls: list[str] = []

    def __call__(self, url, params=None, timeout=None):
        op = url.rsplit("/", 1)[-1]
        self.calls.append(op)
        r = self.handler(op)
        if isinstance(r, BaseException):
            raise r
        return r


def ok_json(items):
    return {"response": {"header": {"resultCode": "00", "resultMsg": "NORMAL_SERVICE"},
                         "body": {"items": {"item": items}}}}


def ncst_items(t1h="9.0", reh="45", wsd="2.1", pty="0", drop=()):
    vals = {"T1H": t1h, "REH": reh, "WSD": wsd, "PTY": pty}
    return [{"category": k, "obsrValue": v} for k, v in vals.items() if k not in drop]


def fcst_items():
    now = datetime.now(m.KST)
    out = []
    for h in range(1, 4):
        t = (now + timedelta(hours=h)).strftime("%H00")
        d = (now + timedelta(hours=h)).strftime("%Y%m%d")
        out.append({"category": "SKY", "fcstDate": d, "fcstTime": t, "fcstValue": "1"})
        out.append({"category": "T1H", "fcstDate": d, "fcstTime": t, "fcstValue": str(8 + h)})
    return out


def good_handler(**ncst_kw):
    def h(op):
        if op == "getUltraSrtNcst":
            return FakeResp(200, ok_json(ncst_items(**ncst_kw)))
        return FakeResp(200, ok_json(fcst_items()))
    return h


AUTH_XML = (
    "<OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>SERVICE ERROR</errMsg>"
    "<returnAuthMsg>SERVICE_KEY_IS_NOT_REGISTERED_ERROR</returnAuthMsg>"
    "<returnReasonCode>30</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>"
)


def row_count() -> int:
    conn = m._db()
    try:
        return conn.execute("SELECT COUNT(*) FROM weather_logs").fetchone()[0]
    finally:
        conn.close()


def reset(clear_db: bool = True) -> None:
    m._cache.update(data=None, ts=0.0, ttl=m.CACHE_TTL_SECONDS)
    m._last_good["data"] = None
    m._auth_block.update(until=0.0, reason="")
    m._logs.clear()
    m.KMA_SERVICE_KEY = REAL_KEY or "dummy-test-key"
    m.requests.get = REAL_GET
    if clear_db:
        conn = m._db()
        with conn:
            conn.execute("DELETE FROM weather_logs")
        conn.close()


def use(handler) -> FakeGet:
    fg = FakeGet(handler)
    m.requests.get = fg
    return fg


def logs(level=None) -> list[str]:
    return [l.message for l in m._logs if level is None or l.level == level]


def seed_success() -> m.WeatherResponse:
    """모킹된 정상 응답으로 1건 수집(메모리 캐시 + DB 1행)."""
    use(good_handler())
    w = m.get_current_weather(force=True)
    assert w.source == "KMA" and w.temperature == 9.0, w
    return w


# ---------------------------------------------------------------------------
# 테스트
# ---------------------------------------------------------------------------
def test_live_kma():
    reset()
    m.requests.get = REAL_GET
    w = m.get_current_weather(force=True)
    errs = logs("ERROR")
    assert w.source == "KMA", f"실 KMA 응답 실패: source={w.source}, errors={errs}"
    assert w.temperature is not None and not w.stale
    assert not errs, errs
    assert row_count() == 1
    print(f"    live: {w.temperature}°C {w.condition} 관측 {w.observed_at} trend={len(w.trend)}")


def test_success_mock_inserts():
    reset()
    w = seed_success()
    assert row_count() == 1 and w.stale is False and w.cached_from is None
    assert m._cache["ttl"] == m.CACHE_TTL_SECONDS


def test_403_no_cache_fallback_and_backoff():
    reset()
    fg = use(lambda op: FakeResp(403, text=AUTH_XML))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback" and w.temperature is None
    assert row_count() == 0
    assert fg.calls == ["getUltraSrtNcst"], f"인증 오류는 재시도하면 안 됨: {fg.calls}"
    assert any("인증 오류" in s and ("serviceKey" in s or "authKey" in s) for s in logs("ERROR")), logs()
    assert m._cache["ttl"] == m.FAILURE_CACHE_TTL_SECONDS
    # 백오프: 즉시 다시 호출(force)해도 KMA를 두드리지 않는다
    m.get_current_weather(force=True)
    assert fg.calls == ["getUltraSrtNcst"], f"백오프 중 재호출 발생: {fg.calls}"
    assert any("호출 보류" in s for s in logs("ERROR"))


def test_403_json_body():
    reset()
    use(lambda op: FakeResp(403, json_body={"result": {"status": 403, "message": "Forbidden"}}))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback"
    assert any("HTTP 403" in s and "인증 오류" in s for s in logs("ERROR")), logs()


def test_200_xml_auth_error_classified():
    reset()
    fg = use(lambda op: FakeResp(200, text=AUTH_XML))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback"
    assert fg.calls == ["getUltraSrtNcst"]
    assert any("SERVICE_KEY_IS_NOT_REGISTERED_ERROR" in s and "인증 오류" in s for s in logs("ERROR")), logs()


def test_403_with_memory_cache():
    reset()
    good = seed_success()
    use(lambda op: FakeResp(403, text=AUTH_XML))
    w = m.get_current_weather(force=True)
    assert w.source == "cache" and w.stale is True
    assert w.temperature == good.temperature and w.condition == good.condition
    assert w.observed_at == good.observed_at and w.cached_from == good.fetched_at
    assert "캐시된 KMA 데이터" in w.source_name and good.observed_at in w.source_name
    assert row_count() == 1, "캐시 폴백은 DB에 적재하면 안 됨"
    assert m._cache["ttl"] == m.FAILURE_CACHE_TTL_SECONDS


def test_timeout_retry_once_with_db_cache():
    reset()
    seed_success()
    m._last_good["data"] = None  # 메모리 캐시 없음 → DB 최신 KMA 행 사용 (서버 재시작 상황)
    fg = use(lambda op: requests.Timeout("timed out"))
    w = m.get_current_weather(force=True)
    assert fg.calls == ["getUltraSrtNcst", "getUltraSrtNcst"], f"일시 오류는 1회만 재시도: {fg.calls}"
    assert w.source == "cache" and w.stale and w.temperature == 9.0
    assert any("캐시 폴백 사용 (DB" in s for s in logs("WARN"))
    assert row_count() == 1


def test_5xx_retry_then_fallback():
    reset()
    fg = use(lambda op: FakeResp(503, text="<html>maintenance</html>"))
    w = m.get_current_weather(force=True)
    assert len(fg.calls) == 2 and w.source == "fallback" and row_count() == 0


def test_transient_then_recover():
    reset()
    state = {"n": 0}

    def h(op):
        if op == "getUltraSrtNcst":
            state["n"] += 1
            if state["n"] == 1:
                return requests.ConnectionError("reset")
        return good_handler()(op)
    use(h)
    w = m.get_current_weather(force=True)
    assert w.source == "KMA" and row_count() == 1


def test_stale_db_cache_not_used():
    reset()
    old = (datetime.now(m.KST) - timedelta(hours=4)).strftime("%Y-%m-%d %H:00")
    conn = m._db()
    with conn:
        conn.execute(
            "INSERT INTO weather_logs (timestamp, temperature, condition, humidity, wind_speed, source, observed_at)"
            " VALUES (?, 5.0, '맑음', 40, 1.0, 'KMA', ?)", (old + ":05", old))
    conn.close()
    use(lambda op: requests.Timeout("t"))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback", "3시간 초과 캐시는 쓰면 안 됨"
    assert row_count() == 1


def test_parse_missing_t1h():
    reset()
    use(good_handler(drop=("T1H",)))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback" and row_count() == 0
    assert any("T1H" in s for s in logs("ERROR"))


def test_parse_non_numeric_t1h_uses_cache():
    reset()
    seed_success()
    use(good_handler(t1h="-"))
    w = m.get_current_weather(force=True)
    assert w.source == "cache" and row_count() == 1
    assert any("비정상" in s for s in logs("ERROR"))


def test_parse_non_numeric_optional_fields():
    reset()
    use(good_handler(reh="강수없음", wsd="+900"))
    w = m.get_current_weather(force=True)
    assert w.source == "KMA" and w.temperature == 9.0
    assert w.humidity is None and w.wind_speed is None
    assert row_count() == 1


def test_broken_structure():
    reset()
    use(lambda op: FakeResp(200, json_body={"response": {"header": {"resultCode": "00"}}}))
    w = m.get_current_weather(force=True)
    assert w.source == "fallback"
    assert any("응답 구조 오류" in s for s in logs("ERROR"))


def test_ingest_refuses_cache():
    reset()
    seed_success()
    use(lambda op: requests.Timeout("t"))
    try:
        m.api_weather_logs_ingest()
    except m.HTTPException as e:
        assert e.status_code == 502
    else:
        raise AssertionError("캐시 폴백 상황에서 인게스트가 성공하면 안 됨")
    assert row_count() == 1


def test_ingest_success():
    reset()
    use(good_handler())
    row = m.api_weather_logs_ingest()
    assert row.source == "KMA" and row_count() == 1


def test_empty_key_fallback():
    reset()
    m.KMA_SERVICE_KEY = ""
    fg = use(good_handler())
    w = m.get_current_weather(force=True)
    assert w.source == "fallback" and not fg.calls and row_count() == 0


def test_failure_cache_short_ttl():
    reset()
    use(lambda op: requests.Timeout("t"))
    m.get_current_weather(force=True)
    assert m._cache["data"].source == "fallback" and m._cache["ttl"] == 60
    # TTL 경과 후에는 다시 KMA를 호출해 복구한다
    m._cache["ts"] -= 61
    use(good_handler())
    assert m.get_current_weather().source == "KMA"


def main() -> int:
    live = "--no-live" not in sys.argv
    tests = [(n, f) for n, f in globals().items() if n.startswith("test_") and callable(f)]
    if not live:
        tests = [(n, f) for n, f in tests if n != "test_live_kma"]
    failed = 0
    try:
        for name, fn in tests:
            try:
                fn()
                print(f"PASS {name}")
            except Exception as e:  # noqa: BLE001
                failed += 1
                print(f"FAIL {name}: {type(e).__name__}: {e}")
    finally:
        reset(clear_db=False)
        try:
            TEST_DB.unlink(missing_ok=True)
            os.rmdir(_tmpdir)
        except OSError:
            pass
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
