"""
myAISky - AI Weather & Agent Monitoring Dashboard (1교시 백엔드)

실행:
    pip install -r requirements.txt
    uvicorn app:app --reload --host 127.0.0.1 --port 8000

환경 변수 (선택):
    KMA_SERVICE_KEY  공공데이터포털 '기상청_단기예보 조회서비스' 인증키(Decoding 키).
                     없으면 키가 필요 없는 Open-Meteo API로 자동 대체됩니다.
    MYAISKY_LOCATION 표시할 지역 이름 (기본: 서울)
    MYAISKY_LAT / MYAISKY_LON   위도/경도 (기본: 서울시청)
    MYAISKY_NX / MYAISKY_NY     기상청 격자 좌표 (기본: 60 / 127, 서울)
"""

from __future__ import annotations

import os
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import requests
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# 설정
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
IMAGES_DIR = BASE_DIR / "images"
KST = timezone(timedelta(hours=9))

KMA_SERVICE_KEY = os.getenv("KMA_SERVICE_KEY", "").strip()
LOCATION_NAME = os.getenv("MYAISKY_LOCATION", "서울")
LAT = float(os.getenv("MYAISKY_LAT", "37.5665"))
LON = float(os.getenv("MYAISKY_LON", "126.9780"))
KMA_NX = int(os.getenv("MYAISKY_NX", "60"))
KMA_NY = int(os.getenv("MYAISKY_NY", "127"))

CACHE_TTL_SECONDS = 300  # 같은 데이터를 5분 동안 재사용 (API 호출량 절약)
HTTP_TIMEOUT = 5

KMA_NCST_URL = "https://apis.data.go.kr/1360000/VilageFcstInfoService_2.0/getUltraSrtNcst"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# 기상청 초단기실황 강수형태(PTY) 코드
KMA_PTY = {"0": "강수 없음", "1": "비", "2": "비/눈", "3": "눈", "5": "빗방울", "6": "빗방울눈날림", "7": "눈날림"}

# Open-Meteo WMO weather code
WMO_CODES = {
    0: "맑음", 1: "대체로 맑음", 2: "구름 조금", 3: "흐림",
    45: "안개", 48: "서리 안개",
    51: "약한 이슬비", 53: "이슬비", 55: "강한 이슬비",
    61: "약한 비", 63: "비", 65: "강한 비",
    66: "약한 어는 비", 67: "어는 비",
    71: "약한 눈", 73: "눈", 75: "강한 눈", 77: "싸락눈",
    80: "약한 소나기", 81: "소나기", 82: "강한 소나기",
    85: "약한 눈소나기", 86: "강한 눈소나기",
    95: "뇌우", 96: "우박 동반 뇌우", 99: "강한 우박 동반 뇌우",
}


# ---------------------------------------------------------------------------
# 데이터 모델
# ---------------------------------------------------------------------------
class TrendPoint(BaseModel):
    time: str  # "HH:MM"
    temperature: float


class WeatherResponse(BaseModel):
    location: str
    temperature: Optional[float]
    humidity: Optional[float]
    wind_speed: Optional[float]  # m/s
    condition: str
    source: str  # "KMA" | "Open-Meteo" | "fallback"
    observed_at: str
    fetched_at: str
    trend: list[TrendPoint] = []
    analysis: str = ""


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
def _kma_base_datetime(now: datetime) -> tuple[str, str]:
    """초단기실황은 매시 정각 자료가 약 40분 이후에 제공되므로 40분을 빼고 정시로 내림."""
    t = now - timedelta(minutes=40)
    return t.strftime("%Y%m%d"), t.strftime("%H00")


def fetch_kma_current() -> dict:
    """기상청 초단기실황(getUltraSrtNcst)에서 현재 기온/습도/풍속/강수형태를 가져온다."""
    if not KMA_SERVICE_KEY:
        raise RuntimeError("KMA_SERVICE_KEY가 설정되지 않았습니다.")

    base_date, base_time = _kma_base_datetime(datetime.now(KST))
    params = {
        "serviceKey": KMA_SERVICE_KEY,
        "pageNo": 1,
        "numOfRows": 100,
        "dataType": "JSON",
        "base_date": base_date,
        "base_time": base_time,
        "nx": KMA_NX,
        "ny": KMA_NY,
    }
    resp = requests.get(KMA_NCST_URL, params=params, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    body = resp.json()["response"]
    if body["header"]["resultCode"] != "00":
        raise RuntimeError(f"KMA 오류: {body['header']['resultMsg']}")

    values = {item["category"]: item["obsrValue"] for item in body["body"]["items"]["item"]}
    return {
        "temperature": float(values["T1H"]) if "T1H" in values else None,
        "humidity": float(values["REH"]) if "REH" in values else None,
        "wind_speed": float(values["WSD"]) if "WSD" in values else None,
        "condition": KMA_PTY.get(str(values.get("PTY", "0")), "알 수 없음"),
        "observed_at": f"{base_date[:4]}-{base_date[4:6]}-{base_date[6:]} {base_time[:2]}:00",
        "source": "KMA",
    }


def fetch_open_meteo() -> dict:
    """Open-Meteo(무료, 인증키 불필요)에서 현재 날씨와 전후 12시간 기온 추이를 가져온다."""
    params = {
        "latitude": LAT,
        "longitude": LON,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "hourly": "temperature_2m",
        "past_hours": 12,
        "forecast_hours": 12,
        "wind_speed_unit": "ms",
        "timezone": "Asia/Seoul",
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    data = resp.json()
    cur = data["current"]
    hourly = data.get("hourly", {})
    trend = [
        {"time": t[-5:], "temperature": temp}
        for t, temp in zip(hourly.get("time", []), hourly.get("temperature_2m", []))
        if temp is not None
    ]
    return {
        "temperature": cur.get("temperature_2m"),
        "humidity": cur.get("relative_humidity_2m"),
        "wind_speed": cur.get("wind_speed_10m"),
        "condition": WMO_CODES.get(cur.get("weather_code"), "알 수 없음"),
        "observed_at": cur.get("time", "").replace("T", " "),
        "source": "Open-Meteo",
        "trend": trend,
    }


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
        parts.append(f"최근 24시간 기온 범위는 {min(temps):.1f}°C ~ {max(temps):.1f}°C입니다.")
    return " ".join(parts)


_cache: dict = {"data": None, "ts": 0.0}


def get_current_weather(force: bool = False) -> WeatherResponse:
    """KMA → Open-Meteo → 가짜 데이터 순으로 시도하여 현재 날씨를 반환한다 (5분 캐시)."""
    if not force and _cache["data"] and time.time() - _cache["ts"] < CACHE_TTL_SECONDS:
        return _cache["data"]

    weather: Optional[dict] = None
    trend: list = []

    if KMA_SERVICE_KEY:
        try:
            weather = fetch_kma_current()
            add_log(f"기상청 초단기실황 수신 완료 ({weather['temperature']}°C)", "SUCCESS")
        except Exception as e:  # noqa: BLE001 - 대시보드는 어떤 실패에도 계속 동작해야 함
            add_log(f"기상청 API 실패, Open-Meteo로 대체: {e}", "WARN")

    try:
        om = fetch_open_meteo()
        trend = om.pop("trend", [])
        if weather is None:
            weather = om
            add_log(f"Open-Meteo 현재 날씨 수신 완료 ({om['temperature']}°C, {om['condition']})", "SUCCESS")
        else:
            add_log(f"Open-Meteo 기온 추이 {len(trend)}개 지점 수신", "INFO")
    except Exception as e:  # noqa: BLE001
        add_log(f"Open-Meteo 호출 실패: {e}", "ERROR")

    if weather is None:
        add_log("모든 외부 API 실패 - 샘플 데이터로 표시합니다.", "WARN")
        weather = {
            "temperature": None, "humidity": None, "wind_speed": None,
            "condition": "데이터 없음", "observed_at": "-", "source": "fallback",
        }

    weather["trend"] = trend
    result = WeatherResponse(
        location=LOCATION_NAME,
        fetched_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        analysis=analyze(weather),
        **weather,
    )
    add_log("분석 완료: " + result.analysis[:40] + ("…" if len(result.analysis) > 40 else ""), "INFO", "AnalysisAgent")
    _cache.update(data=result, ts=time.time())
    return result


# ---------------------------------------------------------------------------
# FastAPI 앱
# ---------------------------------------------------------------------------
def print_run_guide() -> None:
    print(
        "\n"
        "==================== myAISky 실행 안내 ====================\n"
        " 1) 패키지 설치       pip install -r requirements.txt\n"
        " 2) 로컬 실행         uvicorn app:app --reload --host 127.0.0.1 --port 8000\n"
        " 3) 샌드박스/컨테이너 uvicorn app:app --host 0.0.0.0 --port 8000\n"
        "\n"
        " 대시보드   http://127.0.0.1:8000/\n"
        " 날씨 JSON  http://127.0.0.1:8000/api/weather\n"
        " API 문서   http://127.0.0.1:8000/docs\n"
        f" 데이터원   {'기상청(KMA) + Open-Meteo' if KMA_SERVICE_KEY else 'Open-Meteo (KMA_SERVICE_KEY 미설정)'}\n"
        "===========================================================\n",
        flush=True,
    )


@asynccontextmanager
async def lifespan(_: FastAPI):
    print_run_guide()
    add_log("myAISky 샌드박스 부팅 완료 - 24/7 모니터링 시작", "SUCCESS", "System")
    yield


app = FastAPI(title="myAISky", description="AI Weather & Agent Monitoring Dashboard", lifespan=lifespan)

# 실행 위치(cwd)와 관계없이 images/sky.jpg 가 /images/sky.jpg 로 제공되도록 절대 경로로 마운트
IMAGES_DIR.mkdir(exist_ok=True)
app.mount("/images", StaticFiles(directory=IMAGES_DIR), name="images")


@app.get("/", response_class=HTMLResponse)
def dashboard() -> str:
    return DASHBOARD_HTML


@app.get("/api/weather", response_model=WeatherResponse)
def api_weather() -> WeatherResponse:
    return get_current_weather()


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
        f"- 관측 시각: {w.observed_at} (출처: {w.source})",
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


# ---------------------------------------------------------------------------
# 대시보드 HTML
# ---------------------------------------------------------------------------
DASHBOARD_HTML = """<!doctype html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>myAISky Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Noto+Sans+KR:wght@400;500;700&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
  :root {
    --cream: #F8F5EE;
    --cream-2: #EFE9DC;
    --ink: #2F2A24;
    --muted: #7A7064;
    --accent: #C9824A;
    --sky: #5B8DB8;
    --charcoal: #26282B;
    --charcoal-2: #1E2023;
    --ok: #3FA66B;
    --radius: 20px;
    --shadow: 0 10px 40px rgba(30, 25, 15, .18), 0 2px 8px rgba(30, 25, 15, .08);
  }
  * { box-sizing: border-box; }
  html, body { margin: 0; min-height: 100%; }
  body {
    font-family: "Noto Sans KR", system-ui, sans-serif;
    color: var(--ink);
    background-color: #9fb7cc;
    background-image: url("/images/sky.jpg");
    background-size: cover;
    background-position: center;
    background-attachment: fixed;
    background-repeat: no-repeat;
    padding: 32px 16px;
  }
  .container {
    max-width: 1200px;
    margin: 0 auto;
    background: rgba(248, 245, 238, .92);
    backdrop-filter: blur(6px);
    -webkit-backdrop-filter: blur(6px);
    border-radius: 28px;
    box-shadow: var(--shadow);
    padding: 28px;
  }
  header { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; flex-wrap: wrap; margin-bottom: 24px; }
  h1 { margin: 0; font-size: 34px; letter-spacing: -.5px; }
  h1 span { color: var(--sky); }
  .subtitle { margin: 4px 0 0; color: var(--muted); font-size: 14px; }
  .badge {
    display: inline-flex; align-items: center; gap: 8px;
    background: #fff; border: 1px solid #DCE9DF; color: #2A6B45;
    padding: 8px 14px; border-radius: 999px; font-size: 13px; font-weight: 500;
    box-shadow: 0 2px 8px rgba(0,0,0,.05);
  }
  .dot { width: 9px; height: 9px; border-radius: 50%; background: var(--ok); box-shadow: 0 0 0 0 rgba(63,166,107,.6); animation: pulse 2s infinite; }
  @keyframes pulse { 0% { box-shadow: 0 0 0 0 rgba(63,166,107,.55);} 70% { box-shadow: 0 0 0 8px rgba(63,166,107,0);} 100% { box-shadow: 0 0 0 0 rgba(63,166,107,0);} }

  .card { background: #fff; border-radius: var(--radius); padding: 20px; box-shadow: 0 2px 12px rgba(40,30,20,.06); border: 1px solid var(--cream-2); }
  .card h2 { margin: 0 0 14px; font-size: 15px; font-weight: 700; color: var(--ink); }

  .stats { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; margin-bottom: 20px; }
  .stat .label { color: var(--muted); font-size: 12px; }
  .stat .value { font-size: 26px; font-weight: 700; margin-top: 6px; font-variant-numeric: tabular-nums; }
  .stat .value small { font-size: 14px; color: var(--muted); font-weight: 500; margin-left: 2px; }

  .main { display: grid; grid-template-columns: 1.4fr 1fr; gap: 20px; margin-bottom: 20px; }
  .left { display: flex; flex-direction: column; gap: 20px; }
  .now { display: flex; align-items: center; gap: 20px; flex-wrap: wrap; }
  .now .temp { font-size: 56px; font-weight: 700; line-height: 1; letter-spacing: -2px; }
  .now .meta { color: var(--muted); font-size: 13px; line-height: 1.7; }
  .now .cond { font-size: 18px; color: var(--ink); font-weight: 500; }
  .analysis { margin-top: 16px; padding: 14px 16px; background: var(--cream); border-radius: 14px; font-size: 14px; line-height: 1.6; border-left: 4px solid var(--accent); }
  #chart { width: 100%; height: 200px; display: block; }
  .chart-empty { color: var(--muted); font-size: 13px; padding: 40px 0; text-align: center; }

  .logs { background: var(--charcoal); color: #D7D9DC; border-radius: var(--radius); padding: 20px; display: flex; flex-direction: column; min-height: 420px; box-shadow: 0 8px 24px rgba(0,0,0,.25); }
  .logs h2 { color: #F3F1EC; display: flex; align-items: center; justify-content: space-between; }
  .logs h2 .live { font-size: 11px; color: #7ee0a5; font-weight: 500; display: flex; align-items: center; gap: 6px; }
  .log-body { flex: 1; background: var(--charcoal-2); border-radius: 12px; padding: 12px; overflow-y: auto; max-height: 460px; font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 12px; line-height: 1.7; }
  .log-line { white-space: pre-wrap; word-break: break-word; }
  .log-time { color: #6E7378; }
  .log-agent { color: #8FB8DE; }
  .lv-INFO { color: #C9CDD2; } .lv-SUCCESS { color: #7EE0A5; } .lv-WARN { color: #F2C46D; } .lv-ERROR { color: #FF8A80; }

  .control { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
  .control .spacer { flex: 1; }
  button {
    font: inherit; font-size: 14px; font-weight: 500; border: none; cursor: pointer;
    padding: 11px 18px; border-radius: 12px; transition: transform .1s, box-shadow .2s, opacity .2s;
  }
  button:active { transform: translateY(1px); }
  button:disabled { opacity: .5; cursor: progress; }
  .btn-primary { background: var(--sky); color: #fff; box-shadow: 0 4px 12px rgba(91,141,184,.35); }
  .btn-secondary { background: var(--accent); color: #fff; box-shadow: 0 4px 12px rgba(201,130,74,.35); }
  .toggle { display: flex; align-items: center; gap: 8px; font-size: 13px; color: var(--muted); }
  #report { margin-top: 14px; display: none; white-space: pre-wrap; background: var(--cream); padding: 14px 16px; border-radius: 12px; font-size: 13px; line-height: 1.7; border: 1px dashed #D8CFBF; }

  @media (max-width: 900px) {
    .stats { grid-template-columns: repeat(2, 1fr); }
    .main { grid-template-columns: 1fr; }
    .logs { min-height: 300px; }
  }
  @media (max-width: 480px) {
    body { padding: 16px; }
    .container { padding: 18px; border-radius: 22px; }
    h1 { font-size: 28px; }
    .now .temp { font-size: 44px; }
  }
</style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>my<span>AI</span>Sky</h1>
      <p class="subtitle">AI Weather &amp; Agent Monitoring Dashboard</p>
    </div>
    <div class="badge"><span class="dot"></span> 24/7 Sandbox Active</div>
  </header>

  <section class="stats">
    <div class="card stat"><div class="label">현재 기온</div><div class="value" id="s-temp">--</div></div>
    <div class="card stat"><div class="label">습도</div><div class="value" id="s-hum">--</div></div>
    <div class="card stat"><div class="label">풍속</div><div class="value" id="s-wind">--</div></div>
    <div class="card stat"><div class="label">마지막 동기화</div><div class="value" id="s-sync" style="font-size:20px">--</div></div>
  </section>

  <section class="main">
    <div class="left">
      <div class="card">
        <h2>실시간 기상 데이터 분석</h2>
        <div class="now">
          <div class="temp" id="n-temp">--°</div>
          <div class="meta">
            <div class="cond" id="n-cond">불러오는 중…</div>
            <div id="n-loc">-</div>
            <div id="n-src">-</div>
          </div>
        </div>
        <div class="analysis" id="n-analysis">AI 에이전트가 데이터를 분석하고 있습니다…</div>
      </div>
      <div class="card">
        <h2>온도 트렌드 (전후 12시간)</h2>
        <div id="chart-wrap"><div class="chart-empty">데이터 대기 중</div></div>
      </div>
    </div>

    <aside class="logs">
      <h2>AI 에이전트 실시간 로그 <span class="live"><span class="dot"></span>LIVE</span></h2>
      <div class="log-body" id="log-body"></div>
    </aside>
  </section>

  <section class="card">
    <h2>Manual Control Panel</h2>
    <div class="control">
      <button class="btn-primary" id="btn-sync">데이터 동기화</button>
      <button class="btn-secondary" id="btn-report">리포트 생성</button>
      <span class="spacer"></span>
      <label class="toggle"><input type="checkbox" id="auto" checked> 5분마다 자동 동기화</label>
    </div>
    <div id="report"></div>
  </section>
</div>

<script>
const $ = (id) => document.getElementById(id);
const fmt = (v, d = 1) => (v === null || v === undefined) ? "--" : Number(v).toFixed(d);

function renderWeather(w) {
  $("s-temp").innerHTML = `${fmt(w.temperature)}<small>°C</small>`;
  $("s-hum").innerHTML = `${fmt(w.humidity, 0)}<small>%</small>`;
  $("s-wind").innerHTML = `${fmt(w.wind_speed)}<small>m/s</small>`;
  $("s-sync").textContent = w.fetched_at.slice(11, 16);
  $("n-temp").textContent = `${fmt(w.temperature)}°`;
  $("n-cond").textContent = w.condition;
  $("n-loc").textContent = `📍 ${w.location} · 관측 ${w.observed_at}`;
  $("n-src").textContent = `데이터 출처: ${w.source}`;
  $("n-analysis").textContent = w.analysis;
  renderChart(w.trend || []);
}

function renderChart(points) {
  const wrap = $("chart-wrap");
  if (points.length < 2) { wrap.innerHTML = '<div class="chart-empty">추이 데이터가 없습니다</div>'; return; }
  const W = 640, H = 200, P = { l: 36, r: 12, t: 16, b: 26 };
  const temps = points.map(p => p.temperature);
  let min = Math.floor(Math.min(...temps) - 1), max = Math.ceil(Math.max(...temps) + 1);
  const x = i => P.l + i * (W - P.l - P.r) / (points.length - 1);
  const y = t => P.t + (max - t) * (H - P.t - P.b) / (max - min);
  const line = points.map((p, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(p.temperature).toFixed(1)}`).join(" ");
  const area = `${line} L${x(points.length - 1)},${H - P.b} L${x(0)},${H - P.b} Z`;
  const nowIdx = Math.floor(points.length / 2);
  let grid = "", labels = "";
  for (let k = 0; k <= 3; k++) {
    const t = min + (max - min) * k / 3, yy = y(t);
    grid += `<line x1="${P.l}" x2="${W - P.r}" y1="${yy}" y2="${yy}" stroke="#EFE9DC"/>`;
    grid += `<text x="${P.l - 6}" y="${yy + 4}" text-anchor="end" font-size="11" fill="#7A7064">${t.toFixed(0)}°</text>`;
  }
  points.forEach((p, i) => { if (i % 4 === 0) labels += `<text x="${x(i)}" y="${H - 6}" text-anchor="middle" font-size="11" fill="#7A7064">${p.time}</text>`; });
  const dots = points.map((p, i) => `<circle cx="${x(i)}" cy="${y(p.temperature)}" r="${i === nowIdx ? 5 : 2.5}" fill="${i === nowIdx ? "#C9824A" : "#5B8DB8"}"><title>${p.time} ${p.temperature}°C</title></circle>`).join("");
  wrap.innerHTML = `<svg id="chart" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="온도 트렌드">
    <defs><linearGradient id="g" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#5B8DB8" stop-opacity=".28"/><stop offset="1" stop-color="#5B8DB8" stop-opacity="0"/></linearGradient></defs>
    ${grid}<path d="${area}" fill="url(#g)"/><path d="${line}" fill="none" stroke="#5B8DB8" stroke-width="2.5" stroke-linejoin="round"/>
    <line x1="${x(nowIdx)}" x2="${x(nowIdx)}" y1="${P.t}" y2="${H - P.b}" stroke="#C9824A" stroke-dasharray="4 4"/>
    ${dots}${labels}</svg>`;
}

function esc(s) { return String(s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); }

async function loadLogs() {
  try {
    const logs = await (await fetch("/api/logs?limit=80")).json();
    const body = $("log-body");
    const atBottom = body.scrollHeight - body.scrollTop - body.clientHeight < 30;
    body.innerHTML = logs.map(l =>
      `<div class="log-line"><span class="log-time">[${l.time}]</span> <span class="log-agent">${esc(l.agent)}</span> <span class="lv-${l.level}">${l.level}</span> ${esc(l.message)}</div>`
    ).join("");
    if (atBottom) body.scrollTop = body.scrollHeight;
  } catch (e) { /* 서버 재시작 중에는 무시 */ }
}

async function call(url, method = "GET") {
  const r = await fetch(url, { method });
  if (!r.ok) throw new Error(`${r.status}`);
  return r.json();
}

async function loadWeather(force = false) {
  try { renderWeather(await call(force ? "/api/sync" : "/api/weather", force ? "POST" : "GET")); }
  catch (e) { $("n-cond").textContent = "데이터 로드 실패"; }
  loadLogs();
}

$("btn-sync").onclick = async (e) => {
  e.target.disabled = true; e.target.textContent = "동기화 중…";
  await loadWeather(true);
  e.target.disabled = false; e.target.textContent = "데이터 동기화";
};
$("btn-report").onclick = async (e) => {
  e.target.disabled = true;
  try {
    const r = await call("/api/report", "POST");
    $("report").style.display = "block";
    $("report").textContent = `생성 시각: ${r.generated_at}\\n\\n${r.report}`;
  } catch (err) { alert("리포트 생성 실패"); }
  e.target.disabled = false; loadLogs();
};

loadWeather();
setInterval(loadLogs, 5000);
setInterval(() => { if ($("auto").checked) loadWeather(true); }, 5 * 60 * 1000);
</script>
</body>
</html>
"""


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
        uvicorn.run("app:app", host=host, port=port, reload=True)
