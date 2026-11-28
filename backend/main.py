"""
myAISky - AI Weather & Agent Monitoring Dashboard (백엔드)

실행 (프로젝트 루트에서):
    pip install -r requirements.txt
    run.bat                                   # Windows
    uvicorn backend.main:app --reload         # 직접 실행

구조:
    backend/main.py            FastAPI 앱 (이 파일)
    backend/weather_logs.db    SQLite DB (자동 생성, git 제외)
    frontend/index.html        대시보드
    frontend/images/           정적 이미지 (/images/... 로 제공)
    .env                       인증키 등 비밀 값 (프로젝트 루트, git 제외)

환경 변수 (선택):
    KMA_SERVICE_KEY  기상청 단기예보 조회서비스 인증키 (필수)
                       - 공공데이터포털(apis.data.go.kr): 일반 인증키(Decoding) → serviceKey 로 전송
                       - 기상청 API허브(apihub.kma.go.kr): authKey → authKey 로 전송
    KMA_ENDPOINT     서비스 URL (기본: 공공데이터포털 VilageFcstInfoService_2.0)
    MYAISKY_LOCATION 표시할 지역 이름 (기본: 서울)
    MYAISKY_NX / MYAISKY_NY     기상청 격자 좌표 (기본: 55 / 127, 서울)

데이터 소스: Korea Meteorological Administration (KMA) 단기예보 조회서비스
    getUltraSrtNcst  초단기실황 - 기온(T1H)·습도(REH)·풍속(WSD)·강수형태(PTY)
    getUltraSrtFcst  초단기예보 - 하늘상태(SKY), 향후 6시간 기온(T1H) 추이
    MYAISKY_DB       SQLite 파일 경로 (기본: backend/weather_logs.db)
"""

from __future__ import annotations

import os
import re
import sqlite3
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# 설정
# ---------------------------------------------------------------------------
BACKEND_DIR = Path(__file__).resolve().parent
PROJECT_DIR = BACKEND_DIR.parent
FRONTEND_DIR = PROJECT_DIR / "frontend"
IMAGES_DIR = FRONTEND_DIR / "images"
KST = timezone(timedelta(hours=9))



def _load_env_file(path: Path) -> None:
    """.env 로더 (외부 패키지 없이).

    두 가지 형식을 모두 지원:
      KEY=VALUE                (표준 형식)
      라벨, 값                  (공공데이터포털 화면을 복사한 형식, 예: '일반 인증키, xxxx')
    이미 설정된 OS 환경 변수는 덮어쓰지 않는다.
    """
    if not path.is_file():
        return
    label_map = {"end point": "KMA_ENDPOINT", "endpoint": "KMA_ENDPOINT", "일반 인증키": "KMA_SERVICE_KEY"}
    for raw in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line and "," not in line.split("=", 1)[0]:
            key, value = line.split("=", 1)
        elif "," in line:
            label, value = line.split(",", 1)
            key = label_map.get(label.strip().lower())
            if not key:
                continue
        else:
            continue
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file(PROJECT_DIR / ".env")

KMA_SERVICE_KEY = os.getenv("KMA_SERVICE_KEY", "").strip()
KMA_ENDPOINT = os.getenv(
    "KMA_ENDPOINT", "https://apis.data.go.kr/1360000/VilageFcstInfoService_2.0"
).strip().rstrip("/")
KMA_AUTH_PARAM = "authKey" if "apihub.kma.go.kr" in KMA_ENDPOINT else "serviceKey"
LOCATION_NAME = os.getenv("MYAISKY_LOCATION", "서울")
KMA_NX = int(os.getenv("MYAISKY_NX", "55"))
KMA_NY = int(os.getenv("MYAISKY_NY", "127"))

DB_PATH = Path(os.getenv("MYAISKY_DB", str(BACKEND_DIR / "weather_logs.db")))

CACHE_TTL_SECONDS = 300  # 같은 데이터를 5분 동안 재사용 (API 호출량 절약)
FAILURE_CACHE_TTL_SECONDS = 60  # 실패(캐시 폴백/fallback) 결과는 짧게만 재사용 → 빠른 복구
STALE_CACHE_MAX_AGE_SECONDS = 3 * 3600  # 관측 3시간 초과 캐시는 폴백에 쓰지 않음
AUTH_BACKOFF_SECONDS = 300  # 인증/한도 오류 후 이 시간 동안 KMA를 다시 호출하지 않음 (재시도 폭주 방지)
RETRY_DELAY_SECONDS = 1.0  # 일시 오류(타임아웃/연결 실패/5xx) 1회 재시도 전 대기
HTTP_TIMEOUT = 5

SOURCE_CODE = "KMA"  # DB/JSON에 저장되는 출처 코드
SOURCE_NAME = "Korea Meteorological Administration (KMA)"  # 화면·로그 표시용
TREND_PAST_HOURS = 12  # 기온 추이: 과거 관측(DB 적재분) 시간 수

# 기상청 강수형태(PTY) 코드 (초단기)
KMA_PTY = {"0": "강수 없음", "1": "비", "2": "비/눈", "3": "눈", "4": "소나기", "5": "빗방울", "6": "빗방울눈날림", "7": "눈날림"}

# 기상청 하늘상태(SKY) 코드 - 초단기예보에서만 제공
KMA_SKY = {"1": "맑음", "3": "구름많음", "4": "흐림"}


# ---------------------------------------------------------------------------
# 데이터 모델
# ---------------------------------------------------------------------------
class TrendPoint(BaseModel):
    time: str  # "HH:MM"
    temperature: float
    kind: str = "obs"  # obs(과거 실황) | now(현재 실황) | fcst(초단기예보)


class WeatherResponse(BaseModel):
    location: str
    temperature: Optional[float]
    humidity: Optional[float]
    wind_speed: Optional[float]  # m/s
    condition: str
    source: str  # "KMA" | "cache"(마지막 성공 KMA 데이터 재사용) | "fallback"
    source_name: str = SOURCE_NAME
    observed_at: str
    fetched_at: str
    trend: list[TrendPoint] = []
    analysis: str = ""
    stale: bool = False  # True면 실시간이 아닌 캐시 폴백 데이터
    cached_from: Optional[str] = None  # 캐시 폴백일 때 원래 수집 시각 (KST)


class WeatherLogRow(BaseModel):
    id: int
    timestamp: str
    temperature: Optional[float]
    condition: str
    humidity: Optional[float]
    wind_speed: Optional[float]
    source: str
    observed_at: Optional[str]


class LogEntry(BaseModel):
    time: str
    level: str  # INFO | SUCCESS | WARN | ERROR
    agent: str
    message: str


class ReportResponse(BaseModel):
    generated_at: str
    report: str


# ---------------------------------------------------------------------------
# AI 에이전트 로그 (메모리 저장)
# ---------------------------------------------------------------------------
_logs: deque[LogEntry] = deque(maxlen=200)


def add_log(message: str, level: str = "INFO", agent: str = "WeatherAgent") -> None:
    _logs.append(
        LogEntry(time=datetime.now(KST).strftime("%H:%M:%S"), level=level, agent=agent, message=message)
    )


# ---------------------------------------------------------------------------
# 기상 데이터 수집
# ---------------------------------------------------------------------------
class KmaNoData(RuntimeError):
    """resultCode 03 (NO_DATA): 해당 발표시각 자료가 아직 생성되지 않음."""


class KmaAuthError(RuntimeError):
    """HTTP 401/403, 인증키 미등록·만료·IP 미등록, 호출 한도 초과 등 재시도해도 풀리지 않는 오류."""


class KmaTransientError(RuntimeError):
    """타임아웃·연결 실패·HTTP 5xx 등 일시 오류 (1회 재시도 대상)."""


# 공공데이터포털 returnReasonCode / resultCode 중 인증·한도 관련 코드
_KMA_AUTH_CODES = {"20", "22", "30", "31", "32", "33"}
_KMA_AUTH_PATTERN = re.compile(
    r"SERVICE_KEY|ACCESS_DENIED|DEADLINE_HAS_EXPIRED|UNREGISTERED_IP|UNSIGNED_CALL|LIMITED_NUMBER|인증", re.I
)
_auth_block = {"until": 0.0, "reason": ""}


def _auth_hint() -> str:
    return (
        f"인증 오류 – 키/엔드포인트 확인 (현재 {KMA_AUTH_PARAM} 사용; apis.data.go.kr=serviceKey·Decoding 키,"
        " apihub.kma.go.kr=authKey), 활용신청 승인·만료·호출 한도 확인"
    )


def _num(v) -> Optional[float]:
    """KMA 값 → float. 비수치('-', '강수없음' 등)와 결측값(±900 이상)은 None."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if abs(f) >= 900 else f


def _kma_ncst_base(now: datetime, hours_back: int = 0) -> tuple[str, str]:
    """초단기실황: 매시 정시 자료가 10분 이후 생성(활용가이드 기준) → 10분을 빼고 정시로 내림."""
    t = now - timedelta(minutes=10, hours=hours_back)
    return t.strftime("%Y%m%d"), t.strftime("%H00")


def _kma_fcst_base(now: datetime, hours_back: int = 0) -> tuple[str, str]:
    """초단기예보: 매시 30분 발표, 45분 이후 제공 → 45분을 빼고 HH30."""
    t = now - timedelta(minutes=45, hours=hours_back)
    return t.strftime("%Y%m%d"), t.strftime("%H30")


def _kma_request(operation: str, base_date: str, base_time: str, rows: int = 100) -> list[dict]:
    """기상청 단기예보 조회서비스 공통 호출. 실패 시 인증키가 드러나지 않는 메시지로 예외를 던진다."""
    params = {
        KMA_AUTH_PARAM: KMA_SERVICE_KEY,
        "pageNo": 1,
        "numOfRows": rows,
        "dataType": "JSON",
        "base_date": base_date,
        "base_time": base_time,
        "nx": KMA_NX,
        "ny": KMA_NY,
    }
    # raise_for_status()는 인증키가 담긴 URL을 메시지에 넣으므로 쓰지 않는다 (로그에 키 노출 방지).
    for attempt in (1, 2):
        try:
            return _kma_request_once(operation, params, base_date, base_time)
        except KmaTransientError as e:
            if attempt == 2:
                raise
            add_log(f"{e} - {RETRY_DELAY_SECONDS:g}초 후 1회 재시도", "WARN")
            time.sleep(RETRY_DELAY_SECONDS)
    raise AssertionError("unreachable")


def _kma_request_once(operation: str, params: dict, base_date: str, base_time: str) -> list[dict]:
    """1회 호출 + 오류 분류 (KmaAuthError / KmaTransientError / KmaNoData / RuntimeError)."""
    try:
        resp = requests.get(f"{KMA_ENDPOINT}/{operation}", params=params, timeout=HTTP_TIMEOUT)
    except requests.RequestException as e:
        raise KmaTransientError(f"{operation} 연결 실패 ({type(e).__name__})") from None

    # 오류 사유는 정해진 XML 태그 값만 뽑는다 (본문 전체를 로그에 남기지 않음).
    text = resp.text or ""
    m = re.search(r"<returnAuthMsg>(.*?)</returnAuthMsg>|<resultMsg>(.*?)</resultMsg>", text)
    xml_reason = next((g for g in m.groups() if g), "") if m else ""
    xml_code = re.search(r"<(?:returnReasonCode|resultCode)>(\d+)</", text)

    if resp.status_code in (401, 403):
        raise KmaAuthError(f"{operation} HTTP {resp.status_code} {xml_reason}".rstrip())
    if resp.status_code >= 500:
        raise KmaTransientError(f"{operation} HTTP {resp.status_code} {xml_reason}".rstrip())

    try:
        data = resp.json()
    except ValueError:
        # 인증 오류 등은 dataType=JSON이어도 XML로 오는 경우가 있다.
        reason = xml_reason or "응답 형식 오류"
        if _KMA_AUTH_PATTERN.search(reason) or (xml_code and xml_code.group(1) in _KMA_AUTH_CODES):
            raise KmaAuthError(f"{operation} HTTP {resp.status_code} {reason}") from None
        raise RuntimeError(f"{operation} HTTP {resp.status_code} {reason}") from None
    if not isinstance(data, dict):
        raise RuntimeError(f"{operation} 응답 구조 오류")

    if "OpenAPI_ServiceResponse" in data:
        hdr = data["OpenAPI_ServiceResponse"].get("cmmMsgHeader", {}) or {}
        msg = f"{operation} HTTP {resp.status_code} {hdr.get('errMsg', '')} ({hdr.get('returnAuthMsg', '')})"
        if _KMA_AUTH_PATTERN.search(msg) or str(hdr.get("returnReasonCode", "")) in _KMA_AUTH_CODES:
            raise KmaAuthError(msg)
        raise RuntimeError(msg)
    if resp.status_code != 200:
        raise RuntimeError(f"{operation} HTTP {resp.status_code}")
    try:
        header = data["response"]["header"]
        code = str(header["resultCode"])
        msg = header.get("resultMsg", "")
    except (KeyError, TypeError, AttributeError):
        raise RuntimeError(f"{operation} 응답 구조 오류 (response.header 없음)") from None
    if code == "03":
        raise KmaNoData(f"{operation} {base_date} {base_time} 자료 없음")
    if code in _KMA_AUTH_CODES:
        raise KmaAuthError(f"{operation} 오류 {code}: {msg}")
    if code != "00":
        raise RuntimeError(f"{operation} 오류: {msg}")
    try:
        items = data["response"]["body"]["items"]["item"]
    except (KeyError, TypeError):
        raise RuntimeError(f"{operation} 응답 구조 오류 (items 없음)") from None
    if not isinstance(items, list):
        raise RuntimeError(f"{operation} 응답 구조 오류 (item 형식)")
    return items


def _kma_request_latest(operation: str, base_fn, rows: int) -> tuple[str, str, list[dict]]:
    """최신 발표시각을 호출하고, 아직 자료가 없으면(NO_DATA) 한 시간 전 발표분으로 재시도한다."""
    now = datetime.now(KST)
    for hours_back in (0, 1):
        base_date, base_time = base_fn(now, hours_back)
        try:
            return base_date, base_time, _kma_request(operation, base_date, base_time, rows)
        except KmaNoData:
            if hours_back:
                raise
            add_log(f"{operation} {base_time} 발표분 미생성 - 직전 발표분으로 재시도", "WARN")
    raise AssertionError("unreachable")


def fetch_kma_forecast() -> tuple[Optional[str], list[dict]]:
    """초단기예보(getUltraSrtFcst): 가장 가까운 시각의 하늘상태(SKY)와 향후 6시간 기온(T1H)."""
    _, _, items = _kma_request_latest("getUltraSrtFcst", _kma_fcst_base, rows=60)
    items = [i for i in items if isinstance(i, dict)]
    key = lambda i: (str(i.get("fcstDate", "")), str(i.get("fcstTime", "")))  # noqa: E731
    sky_items = sorted((i for i in items if i.get("category") == "SKY"), key=key)
    sky = KMA_SKY.get(str(sky_items[0].get("fcstValue"))) if sky_items else None
    forecast = []
    for i in sorted((i for i in items if i.get("category") == "T1H"), key=key):
        t, v = str(i.get("fcstTime", "")), _num(i.get("fcstValue"))
        if len(t) == 4 and v is not None:  # 비수치·결측 예보값은 건너뜀
            forecast.append({"time": f"{t[:2]}:{t[2:]}", "temperature": v, "kind": "fcst"})
    return sky, forecast


def fetch_kma_current() -> dict:
    """Korea Meteorological Administration (KMA) 실시간 날씨.

    - 초단기실황(getUltraSrtNcst): 기온(T1H), 습도(REH), 풍속(WSD), 강수형태(PTY)
    - 초단기예보(getUltraSrtFcst): 하늘상태(SKY) + 향후 기온 - 실황에는 맑음/흐림 정보가 없어서 보완
    날씨 상태는 비/눈이 오면 강수형태를, 아니면 하늘상태를 사용한다.
    """
    if not KMA_SERVICE_KEY:
        raise RuntimeError("KMA_SERVICE_KEY가 설정되지 않았습니다 (.env 확인).")
    remaining = _auth_block["until"] - time.time()
    if remaining > 0:
        raise KmaAuthError(f"직전 인증 오류로 호출 보류 중 ({int(remaining)}초 남음): {_auth_block['reason']}")

    try:
        base_date, base_time, items = _kma_request_latest("getUltraSrtNcst", _kma_ncst_base, rows=10)
    except KmaAuthError as e:
        _auth_block.update(until=time.time() + AUTH_BACKOFF_SECONDS, reason=str(e))
        raise KmaAuthError(f"{e} → {_auth_hint()} ({AUTH_BACKOFF_SECONDS}초간 재호출 보류)") from None
    values = {i.get("category"): i.get("obsrValue") for i in items if isinstance(i, dict)}
    if "T1H" not in values:
        raise RuntimeError("getUltraSrtNcst 응답에 기온(T1H)이 없습니다.")
    if _num(values["T1H"]) is None:
        raise RuntimeError(f"getUltraSrtNcst 기온(T1H) 값이 비정상입니다 ({str(values['T1H'])[:20]!r}).")

    sky, forecast = None, []
    try:
        sky, forecast = fetch_kma_forecast()
    except Exception as e:  # noqa: BLE001 - 하늘상태/예보는 보조 정보이므로 실패해도 진행
        add_log(f"초단기예보(getUltraSrtFcst) 조회 실패, 실황만 표시: {e}", "WARN")

    pty = str(values.get("PTY", "0"))
    condition = KMA_PTY.get(pty, "알 수 없음") if pty != "0" else (sky or "강수 없음")

    return {
        "temperature": _num(values["T1H"]),
        "humidity": _num(values.get("REH")),
        "wind_speed": _num(values.get("WSD")),
        "condition": condition,
        "observed_at": f"{base_date[:4]}-{base_date[4:6]}-{base_date[6:]} {base_time[:2]}:00",
        "source": SOURCE_CODE,
        "forecast": forecast,
    }


# ---------------------------------------------------------------------------
# SQLite 적재 (weather_logs.db)
# ---------------------------------------------------------------------------
def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_logs (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp    TEXT NOT NULL,      -- 수집 시각 (KST, YYYY-MM-DD HH:MM:SS)
            temperature  REAL,               -- °C
            condition    TEXT NOT NULL,      -- 날씨 상태
            humidity     REAL,               -- %
            wind_speed   REAL,               -- m/s
            source       TEXT NOT NULL,      -- KMA (이전 버전 기록에는 Open-Meteo 존재)
            observed_at  TEXT                -- 관측 기준 시각
        )
        """
    )
    return conn


def save_weather_log(w: "WeatherResponse") -> int:
    """수집한 날씨를 weather_logs 테이블에 INSERT 하고 새 행의 id를 반환한다."""
    conn = _db()
    try:
        with conn:  # 성공 시 commit, 예외 시 rollback
            cur = conn.execute(
                "INSERT INTO weather_logs (timestamp, temperature, condition, humidity, wind_speed, source, observed_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (w.fetched_at, w.temperature, w.condition, w.humidity, w.wind_speed, w.source, w.observed_at),
            )
        return cur.lastrowid
    finally:
        conn.close()


def get_weather_log(log_id: int) -> Optional[WeatherLogRow]:
    conn = _db()
    try:
        row = conn.execute("SELECT * FROM weather_logs WHERE id = ?", (log_id,)).fetchone()
    finally:
        conn.close()
    return WeatherLogRow(**dict(row)) if row else None


def recent_weather_logs(limit: int = 20) -> list[WeatherLogRow]:
    conn = _db()
    try:
        rows = conn.execute("SELECT * FROM weather_logs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    finally:
        conn.close()
    return [WeatherLogRow(**dict(r)) for r in rows]


def analyze(w: dict) -> str:
    """간단한 규칙 기반 분석 문장 (추후 LLM 에이전트로 교체할 자리)."""
    t, h, ws = w.get("temperature"), w.get("humidity"), w.get("wind_speed")
    if t is None:
        return "기상 데이터를 아직 받지 못했습니다."
    parts = []
    if t <= 0:
        parts.append("영하권 추위입니다. 두꺼운 외투를 챙기세요.")
    elif t < 10:
        parts.append("쌀쌀한 날씨입니다. 겉옷이 필요해요.")
    elif t < 23:
        parts.append("활동하기 좋은 선선한 기온입니다.")
    elif t < 30:
        parts.append("따뜻하거나 다소 더운 날씨입니다.")
    else:
        parts.append("무더위입니다. 수분 섭취에 신경 쓰세요.")
    if h is not None:
        parts.append("습도가 높아 다소 눅눅합니다." if h >= 75 else "공기가 건조합니다." if h <= 30 else "습도는 쾌적한 편입니다.")
    if ws is not None and ws >= 9:
        parts.append("바람이 강하게 붑니다.")
    trend = w.get("trend") or []
    if len(trend) >= 2:
        temps = [p["temperature"] for p in trend]
        parts.append(f"최근 관측~6시간 예보 기온 범위는 {min(temps):.1f}°C ~ {max(temps):.1f}°C입니다.")
    return " ".join(parts)


def observed_trend(hours: int = TREND_PAST_HOURS) -> list[dict]:
    """DB에 적재된 KMA 실황에서 관측 시각별 마지막 기온을 뽑아 과거 추이로 사용한다."""
    since = (datetime.now(KST) - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M")
    conn = _db()
    try:
        rows = conn.execute(
            "SELECT observed_at, temperature FROM weather_logs"
            " WHERE id IN (SELECT MAX(id) FROM weather_logs"
            "              WHERE source = ? AND temperature IS NOT NULL AND observed_at >= ?"
            "              GROUP BY observed_at)"
            " ORDER BY observed_at",
            (SOURCE_CODE, since),
        ).fetchall()
    finally:
        conn.close()
    return [{"time": r["observed_at"][11:16], "temperature": r["temperature"], "kind": "obs"} for r in rows]


_cache: dict = {"data": None, "ts": 0.0, "ttl": CACHE_TTL_SECONDS}
_last_good: dict = {"data": None}  # 마지막으로 KMA에서 정상 수신한 WeatherResponse (캐시 폴백용)


def _observed_age_seconds(observed_at: Optional[str]) -> Optional[float]:
    try:
        obs = datetime.strptime(observed_at or "", "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    except ValueError:
        return None
    return (datetime.now(KST) - obs).total_seconds()


def _cache_fallback() -> Optional[WeatherResponse]:
    """KMA 실패 시 마지막 성공 데이터(메모리 → DB 최신 KMA 행)로 응답을 만든다. 관측 3시간 초과면 None."""
    base: Optional[dict] = None
    origin = ""
    good = _last_good["data"]
    if good is not None:
        base = good.model_dump() if hasattr(good, "model_dump") else good.dict()
        origin = "메모리"
    else:
        try:
            conn = _db()
            try:
                row = conn.execute(
                    "SELECT * FROM weather_logs WHERE source = ? AND temperature IS NOT NULL ORDER BY id DESC LIMIT 1",
                    (SOURCE_CODE,),
                ).fetchone()
            finally:
                conn.close()
        except Exception as e:  # noqa: BLE001
            add_log(f"캐시 폴백용 DB 조회 실패: {e}", "WARN", "DBAgent")
            row = None
        if row is not None:
            r = dict(row)
            trend = observed_trend()
            if r["observed_at"] and not any(p["time"] == r["observed_at"][11:16] for p in trend):
                trend.append({"time": r["observed_at"][11:16], "temperature": r["temperature"], "kind": "obs"})
            base = {
                "temperature": r["temperature"], "humidity": r["humidity"], "wind_speed": r["wind_speed"],
                "condition": r["condition"], "observed_at": r["observed_at"] or "-", "fetched_at": r["timestamp"],
                "trend": trend,
            }
            origin = "DB"
    if base is None:
        return None
    age = _observed_age_seconds(base["observed_at"])
    if age is None or age > STALE_CACHE_MAX_AGE_SECONDS:
        add_log(f"캐시 데이터가 너무 오래되어 사용하지 않음 (관측 {base['observed_at']})", "WARN")
        return None
    w = {k: base[k] for k in ("temperature", "humidity", "wind_speed", "condition", "observed_at", "trend")}
    add_log(f"캐시 폴백 사용 ({origin}, 마지막 관측 {base['observed_at']}) - DB 적재 안 함", "WARN")
    return WeatherResponse(
        location=LOCATION_NAME,
        fetched_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        source="cache",
        source_name=f"캐시된 KMA 데이터 (마지막 관측 {base['observed_at']})",
        analysis=f"[캐시된 데이터] {analyze(w)}",
        stale=True,
        cached_from=base["fetched_at"],
        **w,
    )


def get_current_weather(force: bool = False) -> WeatherResponse:
    """Korea Meteorological Administration (KMA) API로 현재 날씨를 받아 분석·적재한다 (5분 캐시).

    KMA 호출이 실패하면 마지막 성공 데이터(관측 3시간 이내)를 출처 'cache'(stale=True)로 재사용하고,
    그것도 없으면 출처 'fallback'(데이터 없음)으로 응답한다.
    cache/fallback 결과는 DB에 적재하지 않으며 60초(FAILURE_CACHE_TTL_SECONDS)만 캐시한다.
    """
    if not force and _cache["data"] and time.time() - _cache["ts"] < _cache.get("ttl", CACHE_TTL_SECONDS):
        return _cache["data"]

    weather: Optional[dict] = None
    forecast: list = []
    try:
        weather = fetch_kma_current()
        forecast = weather.pop("forecast", [])
        add_log(
            f"{SOURCE_NAME} 초단기실황 수신 완료 ({weather['temperature']}°C, {weather['condition']},"
            f" 관측 {weather['observed_at'][11:]})",
            "SUCCESS",
        )
        if forecast:
            add_log(f"{SOURCE_NAME} 초단기예보 기온 {len(forecast)}개 시점 수신", "INFO")
    except Exception as e:  # noqa: BLE001 - 대시보드는 어떤 실패에도 계속 동작해야 함
        weather = None
        add_log(f"{SOURCE_NAME} API 호출 실패: {e}", "ERROR")

    if weather is None:
        cached = None
        try:
            cached = _cache_fallback()
        except Exception as e:  # noqa: BLE001
            add_log(f"캐시 폴백 실패: {e}", "WARN")
        if cached is not None:
            _cache.update(data=cached, ts=time.time(), ttl=FAILURE_CACHE_TTL_SECONDS)
            return cached
        weather = {
            "temperature": None, "humidity": None, "wind_speed": None,
            "condition": "데이터 없음", "observed_at": "-", "source": "fallback",
        }
        trend: list = []
    else:
        past = [p for p in observed_trend() if p["time"] != weather["observed_at"][11:16]]
        now_point = {"time": weather["observed_at"][11:16], "temperature": weather["temperature"], "kind": "now"}
        trend = past + [now_point] + [p for p in forecast if p["time"] != now_point["time"]]

    weather["trend"] = trend
    result = WeatherResponse(
        location=LOCATION_NAME,
        fetched_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        source_name=SOURCE_NAME if weather["source"] == SOURCE_CODE else "외부 API 응답 없음",
        analysis=analyze(weather),
        **weather,
    )
    add_log("분석 완료: " + result.analysis[:40] + ("…" if len(result.analysis) > 40 else ""), "INFO", "AnalysisAgent")

    if result.source == SOURCE_CODE:
        _last_good["data"] = result
        try:
            row_id = save_weather_log(result)
            add_log(f"weather_logs 적재 완료 (#{row_id}, 출처: {SOURCE_NAME})", "SUCCESS", "DBAgent")
        except Exception as e:  # noqa: BLE001
            add_log(f"DB 적재 실패: {e}", "ERROR", "DBAgent")
    ttl = CACHE_TTL_SECONDS if result.source == SOURCE_CODE else FAILURE_CACHE_TTL_SECONDS
    _cache.update(data=result, ts=time.time(), ttl=ttl)
    return result


# ---------------------------------------------------------------------------
# FastAPI 앱
# ---------------------------------------------------------------------------
def print_run_guide() -> None:
    print(
        "\n"
        "==================== myAISky 실행 안내 ====================\n"
        " 1) 패키지 설치       pip install -r requirements.txt\n"
        " 2) 로컬 실행         run.bat  (또는 uvicorn backend.main:app --reload)\n"
        " 3) 샌드박스/컨테이너 uvicorn backend.main:app --host 0.0.0.0 --port 8000\n"
        "\n"
        " 대시보드   http://127.0.0.1:8000/\n"
        " 날씨 JSON  http://127.0.0.1:8000/api/weather\n"
        " DB 기록    http://127.0.0.1:8000/api/weather/logs\n"
        f" DB 파일    {DB_PATH}\n"
        " API 문서   http://127.0.0.1:8000/docs\n"
        f" 데이터원   {SOURCE_NAME} - nx={KMA_NX}, ny={KMA_NY}"
        f"{'' if KMA_SERVICE_KEY else '  ※ KMA_SERVICE_KEY 미설정'}\n"
        "===========================================================\n",
        flush=True,
    )


@asynccontextmanager
async def lifespan(_: FastAPI):
    print_run_guide()
    _db().close()  # 테이블이 없으면 생성
    add_log("myAISky 샌드박스 부팅 완료 - 24/7 모니터링 시작", "SUCCESS", "System")
    yield


app = FastAPI(title="myAISky", description="AI Weather & Agent Monitoring Dashboard", lifespan=lifespan)

# 실행 위치(cwd)와 관계없이 frontend/ 를 찾도록 절대 경로로 마운트
#   frontend/images/sky.jpg -> /images/sky.jpg
#   frontend/<기타 파일>     -> /static/<기타 파일>  (CSS/JS를 분리할 때 사용)
app.mount("/images", StaticFiles(directory=IMAGES_DIR), name="images")
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    return FileResponse(FRONTEND_DIR / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/api/weather", response_model=WeatherResponse)
def api_weather() -> WeatherResponse:
    return get_current_weather()


# --- SQLite 적재 허브 ------------------------------------------------------
# /api/weather, /api/sync 로 새 데이터를 받아올 때마다 자동 적재되며,
# 아래 엔드포인트로 직접 적재/조회할 수도 있다.
@app.get("/api/weather/logs", response_model=list[WeatherLogRow])
def api_weather_logs(limit: int = Query(20, ge=1, le=500)) -> list[WeatherLogRow]:
    """weather_logs 테이블의 최근 기록 (최신순)."""
    return recent_weather_logs(limit)


@app.get("/api/weather/logs/{log_id}", response_model=WeatherLogRow)
def api_weather_log(log_id: int) -> WeatherLogRow:
    row = get_weather_log(log_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"weather_logs #{log_id} 없음")
    return row


@app.post("/api/weather/logs", response_model=WeatherLogRow, status_code=201)
def api_weather_logs_ingest() -> WeatherLogRow:
    """기상 데이터를 즉시 새로 받아와 적재하고, 적재된 행을 반환한다."""
    add_log("수동 DB 적재 요청 수신", "INFO", "ControlPanel")
    w = get_current_weather(force=True)
    rows = recent_weather_logs(1)
    if w.source != SOURCE_CODE or not rows or rows[0].timestamp != w.fetched_at:
        raise HTTPException(status_code=502, detail="외부 기상 API에서 데이터를 받지 못해 적재하지 않았습니다.")
    return rows[0]


@app.post("/api/sync", response_model=WeatherResponse)
def api_sync() -> WeatherResponse:
    """수동 제어 패널: 캐시를 무시하고 즉시 재수집."""
    add_log("수동 데이터 동기화 요청 수신", "INFO", "ControlPanel")
    return get_current_weather(force=True)


@app.post("/api/report", response_model=ReportResponse)
def api_report() -> ReportResponse:
    w = get_current_weather()
    fmt = lambda v, unit: "-" if v is None else f"{v}{unit}"  # noqa: E731
    lines = [
        f"[myAISky 기상 리포트] {w.location}",
        f"- 관측 시각: {w.observed_at} (출처: {w.source_name})",
        f"- 기온 {fmt(w.temperature, '°C')} / 습도 {fmt(w.humidity, '%')} / 풍속 {fmt(w.wind_speed, 'm/s')}",
        f"- 상태: {w.condition}",
        f"- 분석: {w.analysis}",
    ]
    add_log("기상 리포트 생성 완료", "SUCCESS", "ReportAgent")
    return ReportResponse(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), report="\n".join(lines))


@app.get("/api/logs", response_model=list[LogEntry])
def api_logs(limit: int = 50) -> list[LogEntry]:
    return list(_logs)[-limit:]


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "time": datetime.now(KST).isoformat()}


if __name__ == "__main__":
    import asyncio
    import sys

    import uvicorn

    host = os.getenv("MYAISKY_HOST", "127.0.0.1")
    port = int(os.getenv("MYAISKY_PORT", "8000"))

    if sys.platform == "win32":
        # 일부 Windows Python 빌드(예: 앱 번들 Python)에서는 기본 Proactor 루프가
        # 연결 수락 시 WinError 10014를 일으키므로 Selector 루프로 실행한다.
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(uvicorn.Server(uvicorn.Config(app, host=host, port=port)).serve())
    else:
        uvicorn.run("backend.main:app", host=host, port=port, reload=True)
