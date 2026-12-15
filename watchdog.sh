#!/bin/bash
# filter-consumer 자동 재시작 watchdog

CONSUMER_PATH="/home/atlas/consumer/filter-consumer"
LOG_PATH="/tmp/filter-consumer.log"
WATCHDOG_LOG="/tmp/watchdog.log"

cd "$(dirname "$CONSUMER_PATH")" || exit 1

# filter-consumer 프로세스 확인
if ! pgrep -f "$CONSUMER_PATH" > /dev/null 2>&1; then
    echo "[$(date '+%Y/%m/%d %H:%M:%S')] filter-consumer 프로세스 없음 - 재시작 시도" >> "$WATCHDOG_LOG"

    # NSP 서버 연결 확인
    if curl -sk --connect-timeout 5 "https://13.0.239.116/rest-gateway/rest/api/v1/auth/token" > /dev/null 2>&1; then
        nohup "$CONSUMER_PATH" > "$LOG_PATH" 2>&1 &
        sleep 5
        if pgrep -f "$CONSUMER_PATH" > /dev/null 2>&1; then
            echo "[$(date '+%Y/%m/%d %H:%M:%S')] 재시작 성공 (PID: $(pgrep -f "$CONSUMER_PATH"))" >> "$WATCHDOG_LOG"
        else
            echo "[$(date '+%Y/%m/%d %H:%M:%S')] 재시작 실패" >> "$WATCHDOG_LOG"
        fi
    else
        echo "[$(date '+%Y/%m/%d %H:%M:%S')] NSP 서버 접속 불가 - 재시작 보류" >> "$WATCHDOG_LOG"
    fi
fi
