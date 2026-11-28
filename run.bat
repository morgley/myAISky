@echo off
setlocal
chcp 65001 >nul

rem ------------------------------------------------------------
rem  myAISky 서버 실행 (프로젝트 루트에서 backend.main:app 실행)
rem  사용법: run.bat            -> http://127.0.0.1:8000/
rem          run.bat 8080       -> 포트 지정
rem ------------------------------------------------------------

rem 어디서 실행하든 이 파일이 있는 폴더(프로젝트 루트)를 기준으로 동작
cd /d "%~dp0"

set "PORT=%~1"
if "%PORT%"=="" set "PORT=8000"

rem 가상환경이 있으면 그 Python을, 없으면 PATH의 python을 사용
if exist ".venv\Scripts\python.exe" (
    set "PY=.venv\Scripts\python.exe"
) else (
    set "PY=python"
)

"%PY%" -c "import fastapi, uvicorn, requests" 2>nul
if errorlevel 1 (
    echo [myAISky] 필요한 패키지를 설치합니다...
    "%PY%" -m pip install -r requirements.txt || goto :error
)

echo [myAISky] http://127.0.0.1:%PORT%/ 에서 서버를 시작합니다. 종료: Ctrl+C
"%PY%" -m uvicorn backend.main:app --reload --reload-dir backend --reload-dir frontend --host 127.0.0.1 --port %PORT%
goto :eof

:error
echo [myAISky] 패키지 설치에 실패했습니다. 위 오류 메시지를 확인하세요.
pause
exit /b 1
