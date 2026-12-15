package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

type AppConfig struct {
	pocketBaseURL      string
	externalAPIURL     string
	automationBaseURL  string
	logFile            string
	nspHost            string
	nspClientID        string
	nspClientSecret    string
	automationUsername string
	automationPassword string
	examinationID      string
	renewalInterval    time.Duration
	externalMaxRetries int
	externalRetryDelay time.Duration
}

var (
	httpClient     *http.Client
	accessToken    = ""
	refreshToken   = ""
	subscriptionID = ""
	topicID        = ""
	appConfig      AppConfig

	// Kafka Reader 재생성용
	kafkaReader     *kafka.Reader
	kafkaDialer     *kafka.Dialer
	kafkaBrokerAddr string
	readerMutex     sync.Mutex
	topicChanged    = make(chan string, 1) // 토픽 변경 알림 채널

	// 재수집 스크립트 동시 실행 방지 + 쓰로틀링
	automationMutex    sync.Mutex
	automationRunning  = false
	lastAutomationTime time.Time
	automationCooldown = 3 * time.Minute // 쿨다운 3분
)

// AlarmData NSP 알람 데이터 구조
type AlarmData struct {
	Data struct {
		Notification struct {
			EventTime   string `json:"eventTime"`
			AlarmCreate struct {
				AlarmName      string `json:"alarmName"`
				Severity       string `json:"severity"`
				NeName         string `json:"neName"`
				AffectedObject string `json:"affectedObject"`
				ObjectID       string `json:"objectId"`
			} `json:"nsp-fault:alarm-create"`
			AlarmChange map[string]interface{} `json:"nsp-fault:alarm-change"`
			AlarmDelete struct {
				ObjectID string `json:"objectId"`
			} `json:"nsp-fault:alarm-delete"`
		} `json:"ietf-restconf:notification"`
	} `json:"data"`
}

// PocketBase 레코드 구조
type AlarmRecord struct {
	KafkaTimestamp string `json:"kafka_timestamp"`
	KafkaKey       string `json:"kafka_key"`
	KafkaOffset    int64  `json:"kafka_offset"`
	KafkaPartition int    `json:"kafka_partition"`
	TopicID        string `json:"topic_id"`
	EventType      string `json:"event_type"`
	ObjectID       string `json:"object_id"`
	AlarmName      string `json:"alarm_name"`
	Severity       string `json:"severity"`
	NeName         string `json:"ne_name"`
	AffectedObject string `json:"affected_object"`
	ChangedFields  string `json:"changed_fields"`
	RawMessage     string `json:"raw_message"`
}

// 구독 응답 구조
type SubscriptionResponse struct {
	Response struct {
		Status int `json:"status"`
		Data   struct {
			SubscriptionID string `json:"subscriptionId"`
			TopicID        string `json:"topicId"`
			ExpiresAt      int64  `json:"expiresAt"`
		} `json:"data"`
		Errors []string `json:"errors"`
	} `json:"response"`
}

// Automation API 로그인 응답 구조
type AutomationLoginResponse struct {
	Status  int    `json:"status"`
	Message string `json:"message"`
	Content struct {
		Token string `json:"token"`
	} `json:"content"`
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func requiredEnv(key string) (string, error) {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return value, nil
}

func loadConfig() (AppConfig, error) {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return AppConfig{}, fmt.Errorf(".env 로드 실패: %w", err)
	}

	var config AppConfig
	stringValues := map[string]*string{
		"POCKETBASE_URL":            &config.pocketBaseURL,
		"EXTERNAL_API_URL":          &config.externalAPIURL,
		"AUTOMATION_BASE_URL":       &config.automationBaseURL,
		"LOG_FILE":                  &config.logFile,
		"NSP_HOST":                  &config.nspHost,
		"NSP_CLIENT_ID":             &config.nspClientID,
		"NSP_CLIENT_SECRET":         &config.nspClientSecret,
		"AUTOMATION_USERNAME":       &config.automationUsername,
		"AUTOMATION_PASSWORD":       &config.automationPassword,
		"AUTOMATION_EXAMINATION_ID": &config.examinationID,
	}
	for key, destination := range stringValues {
		value, err := requiredEnv(key)
		if err != nil {
			return AppConfig{}, err
		}
		*destination = value
	}

	renewalInterval, err := requiredEnv("RENEWAL_INTERVAL")
	if err != nil {
		return AppConfig{}, err
	}
	config.renewalInterval, err = time.ParseDuration(renewalInterval)
	if err != nil {
		return AppConfig{}, fmt.Errorf("invalid RENEWAL_INTERVAL: %w", err)
	}
	if config.renewalInterval <= 0 {
		return AppConfig{}, fmt.Errorf("RENEWAL_INTERVAL must be a positive duration")
	}

	retryCount, err := requiredEnv("EXTERNAL_MAX_RETRIES")
	if err != nil {
		return AppConfig{}, err
	}
	config.externalMaxRetries, err = strconv.Atoi(retryCount)
	if err != nil {
		return AppConfig{}, fmt.Errorf("invalid EXTERNAL_MAX_RETRIES: %w", err)
	}
	if config.externalMaxRetries < 0 {
		return AppConfig{}, fmt.Errorf("EXTERNAL_MAX_RETRIES must be a non-negative integer")
	}

	retryDelay, err := requiredEnv("EXTERNAL_RETRY_DELAY")
	if err != nil {
		return AppConfig{}, err
	}
	config.externalRetryDelay, err = time.ParseDuration(retryDelay)
	if err != nil {
		return AppConfig{}, fmt.Errorf("invalid EXTERNAL_RETRY_DELAY: %w", err)
	}
	if config.externalRetryDelay <= 0 {
		return AppConfig{}, fmt.Errorf("EXTERNAL_RETRY_DELAY must be a positive duration")
	}

	return config, nil
}

func nspBasicAuthorization() string {
	credentials := appConfig.nspClientID + ":" + appConfig.nspClientSecret
	return base64.StdEncoding.EncodeToString([]byte(credentials))
}

func init() {
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	httpClient = &http.Client{Transport: transport, Timeout: 30 * time.Second}
}

var logFileHandle *os.File

func main() {
	var err error
	appConfig, err = loadConfig()
	if err != nil {
		log.Fatalf("설정 로드 실패: %v", err)
	}

	// Kafka 설정
	kafkaBroker := getEnv("KAFKA_BROKER", "13.0.239.116:9192")
	username := getEnv("KAFKA_USER", "")
	password := getEnv("KAFKA_PASS", "")
	useSASL := getEnv("USE_SASL", "false") == "true"
	useTLS := getEnv("USE_TLS", "true") == "true"

	// 로그 파일 열기
	logFileHandle, err = os.OpenFile(appConfig.logFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("로그 파일 열기 실패: %v", err)
	}
	defer logFileHandle.Close()

	log.Println("========================================")
	log.Println("NSP Fault Notification Consumer (FILTERED)")
	log.Println("Filter: critical, cleared only → External API")
	log.Println("========================================")
	log.Printf("Broker: %s", kafkaBroker)
	log.Printf("Log:    %s", appConfig.logFile)
	log.Printf("DB:     %s", appConfig.pocketBaseURL)
	log.Printf("Renewal: %s 주기", appConfig.renewalInterval)
	log.Println("========================================")

	// 1. 초기 로그인 (client_credentials)
	if err := login(); err != nil {
		log.Fatalf("초기 로그인 실패: %v", err)
	}
	log.Println("로그인 완료")

	// 2. 구독 생성
	if err := createSubscription(); err != nil {
		log.Fatalf("구독 생성 실패: %v", err)
	}
	log.Printf("구독 생성 완료")
	log.Printf("  SubscriptionID: %s", subscriptionID)
	log.Printf("  TopicID: %s", topicID)
	log.Println("========================================")

	// Kafka dialer 설정
	kafkaBrokerAddr = kafkaBroker
	kafkaDialer = &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
	}

	if useSASL && username != "" {
		kafkaDialer.SASLMechanism = plain.Mechanism{
			Username: username,
			Password: password,
		}
	}

	if useTLS {
		kafkaDialer.TLS = &tls.Config{
			InsecureSkipVerify: true,
		}
	}

	// Kafka reader 생성
	kafkaReader = createKafkaReader(topicID)
	defer kafkaReader.Close()

	// 시그널 핸들링
	ctx, cancel := context.WithCancel(context.Background())
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("\n종료 신호 수신...")
		cancel()
	}()

	// 갱신 고루틴 시작 (설정된 주기로 토큰과 구독 갱신)
	go renewalLoop(ctx)

	// 토픽 변경 감시 고루틴 - ReadMessage 블로킹 우회
	readerCtx, readerCancel := context.WithCancel(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case newTopic := <-topicChanged:
				log.Printf("Kafka Reader 토픽 변경: %s → %s", kafkaReader.Config().Topic, newTopic)
				readerCancel() // 현재 ReadMessage 블로킹 해제
				kafkaReader.Close()
				kafkaReader = createKafkaReader(newTopic)
				readerCtx, readerCancel = context.WithCancel(ctx)
				log.Printf("Kafka Reader 재생성 완료 (토픽: %s)", newTopic)
			}
		}
	}()

	log.Println("알림 대기 중... (Ctrl+C로 종료)")
	log.Println("========================================")

	// 메시지 수신 루프
	for {
		msg, err := kafkaReader.ReadMessage(readerCtx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			// readerCtx가 취소된 경우 (토픽 변경) → 재시도
			if readerCtx.Err() != nil {
				time.Sleep(1 * time.Second)
				continue
			}
			log.Printf("오류: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}

		handleNotification(msg, topicID)
	}

	readerCancel()
	log.Println("Consumer 종료됨")
}

// Kafka Reader 생성
func createKafkaReader(topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBrokerAddr},
		Topic:          topic,
		GroupID:        "nsp-fault-consumer-" + time.Now().Format("20060102150405"),
		Dialer:         kafkaDialer,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
}

// 초기 로그인 (client_credentials)
func login() error {
	url := fmt.Sprintf("https://%s/rest-gateway/rest/api/v1/auth/token", appConfig.nspHost)

	payload := map[string]string{"grant_type": "client_credentials"}
	jsonPayload, _ := json.Marshal(payload)

	req, _ := http.NewRequest("POST", url, bytes.NewBuffer(jsonPayload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Basic "+nspBasicAuthorization())

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var result map[string]interface{}
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}

	if token, ok := result["access_token"].(string); ok {
		accessToken = token
	} else {
		return fmt.Errorf("access_token not found")
	}

	if rtoken, ok := result["refresh_token"].(string); ok {
		refreshToken = rtoken
	}

	return nil
}

// 토큰 갱신 (refresh_token 사용)
func refreshAccessToken() error {
	url := fmt.Sprintf("https://%s/rest-gateway/rest/api/v1/auth/token", appConfig.nspHost)

	payload := map[string]string{
		"grant_type":    "refresh_token",
		"refresh_token": refreshToken,
	}
	jsonPayload, _ := json.Marshal(payload)

	req, _ := http.NewRequest("POST", url, bytes.NewBuffer(jsonPayload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Basic "+nspBasicAuthorization())

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var result map[string]interface{}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("응답 파싱 실패: %v", err)
	}

	if token, ok := result["access_token"].(string); ok {
		accessToken = token
	} else {
		return fmt.Errorf("access_token not found in response: %s", string(body))
	}

	// 새 refresh_token이 있으면 갱신
	if rtoken, ok := result["refresh_token"].(string); ok {
		refreshToken = rtoken
	}

	return nil
}

// 구독 생성
func createSubscription() error {
	url := fmt.Sprintf("https://%s:8544/nbi-notification/api/v1/notifications/subscriptions", appConfig.nspHost)

	payload := map[string]interface{}{
		"categories": []map[string]string{
			{"name": "NSP-FAULT"},
		},
	}
	jsonPayload, _ := json.Marshal(payload)

	req, _ := http.NewRequest("POST", url, bytes.NewBuffer(jsonPayload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var subResp SubscriptionResponse
	if err := json.Unmarshal(body, &subResp); err != nil {
		return fmt.Errorf("응답 파싱 실패: %v, body: %s", err, string(body))
	}

	if subResp.Response.Status != 0 {
		return fmt.Errorf("구독 생성 실패: %v", subResp.Response.Errors)
	}

	subscriptionID = subResp.Response.Data.SubscriptionID
	topicID = subResp.Response.Data.TopicID

	return nil
}

// 구독 갱신
func renewSubscription() error {
	url := fmt.Sprintf("https://%s:8544/nbi-notification/api/v1/notifications/subscriptions/%s/renewals",
		appConfig.nspHost, subscriptionID)

	req, _ := http.NewRequest("POST", url, bytes.NewBuffer([]byte("{}")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 || resp.StatusCode == 201 {
		return nil
	}

	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
}

// 갱신 루프 (30분마다 토큰 갱신 + 구독 갱신)
func renewalLoop(ctx context.Context) {
	ticker := time.NewTicker(appConfig.renewalInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Println("========================================")
			log.Println("갱신 시작 (토큰 + 구독)...")

			// 1. 토큰 갱신 (refresh_token 사용)
			if err := refreshAccessToken(); err != nil {
				log.Printf("토큰 갱신 실패: %v", err)
				// 실패시 재로그인 시도
				if err := login(); err != nil {
					log.Printf("재로그인 실패: %v", err)
					continue
				}
				log.Println("재로그인 완료")
			} else {
				log.Println("토큰 갱신 완료")
			}

			// 2. 구독 갱신
			if err := renewSubscription(); err != nil {
				log.Printf("구독 갱신 실패: %v", err)
				log.Println("구독 재생성 시도...")
				oldTopicID := topicID
				if err := createSubscription(); err != nil {
					log.Printf("구독 재생성 실패: %v", err)
				} else {
					log.Printf("구독 재생성 완료 - 새 SubscriptionID: %s, TopicID: %s", subscriptionID, topicID)
					// 토픽이 변경된 경우 Kafka Reader 재생성 알림
					if topicID != oldTopicID {
						log.Printf("토픽 변경 감지: %s → %s", oldTopicID, topicID)
						select {
						case topicChanged <- topicID:
						default:
						}
					}
				}
			} else {
				log.Println("구독 갱신 완료")
			}

			log.Println("========================================")
		}
	}
}

func handleNotification(msg kafka.Message, topicID string) {
	timestamp := fmt.Sprintf("%d", msg.Time.UnixMilli())
	key := string(msg.Key)
	rawMsg := string(msg.Value)

	// 1. 콘솔 출력
	log.Println("========================================")
	log.Printf("새 알림 수신!")
	log.Printf("Timestamp: %s | Partition: %d | Offset: %d",
		timestamp, msg.Partition, msg.Offset)

	// 2. 로그 파일에 append
	logEntry := fmt.Sprintf("[%s] Key=%s Partition=%d Offset=%d\n%s\n\n",
		timestamp, key, msg.Partition, msg.Offset, rawMsg)
	if _, err := logFileHandle.WriteString(logEntry); err != nil {
		log.Printf("로그 파일 쓰기 오류: %v", err)
	}

	// 3. 알람 데이터 파싱
	var alarmData AlarmData
	json.Unmarshal(msg.Value, &alarmData)

	notification := alarmData.Data.Notification

	// 4. 이벤트 타입 감지 및 레코드 생성
	record := AlarmRecord{
		KafkaTimestamp: timestamp,
		KafkaKey:       key,
		KafkaOffset:    msg.Offset,
		KafkaPartition: msg.Partition,
		TopicID:        topicID,
		RawMessage:     rawMsg,
	}

	if notification.AlarmCreate.AlarmName != "" {
		record.EventType = "create"
		record.ObjectID = notification.AlarmCreate.ObjectID
		record.AlarmName = notification.AlarmCreate.AlarmName
		record.Severity = notification.AlarmCreate.Severity
		record.NeName = notification.AlarmCreate.NeName
		record.AffectedObject = notification.AlarmCreate.AffectedObject
		log.Printf("Event: CREATE | Severity: %s | %s", record.Severity, record.AlarmName)
	} else if notification.AlarmChange != nil && len(notification.AlarmChange) > 0 {
		record.EventType = "change"
		if objID, ok := notification.AlarmChange["objectId"].(string); ok {
			record.ObjectID = objID
		}
		changedFields := []string{}
		for field, value := range notification.AlarmChange {
			if field == "objectId" {
				continue
			}
			if valueMap, ok := value.(map[string]interface{}); ok {
				oldVal := valueMap["old-value"]
				newVal := valueMap["new-value"]
				changedFields = append(changedFields, fmt.Sprintf("%s: %v → %v", field, oldVal, newVal))
				if field == "severity" {
					if newSev, ok := newVal.(string); ok {
						record.Severity = newSev
					}
				}
			}
		}
		record.ChangedFields = fmt.Sprintf("%v", changedFields)
		log.Printf("Event: CHANGE | ObjectID: %s | %s", record.ObjectID, record.ChangedFields)
	} else if notification.AlarmDelete.ObjectID != "" {
		record.EventType = "delete"
		record.ObjectID = notification.AlarmDelete.ObjectID
		log.Printf("Event: DELETE | ObjectID: %s", record.ObjectID)
	} else {
		record.EventType = "unknown"
		log.Printf("Event: UNKNOWN")
	}

	// 5. 로컬 PocketBase에 저장 (모든 알람)
	if err := saveToPocketBase(record); err != nil {
		log.Printf("로컬 PocketBase 저장 오류: %v", err)
	} else {
		log.Printf("로컬 PocketBase 저장 완료")
	}

	// 6. 외부 Java API 전송 조건:
	//    - create: severity == "critical" && alarmName에 "Server Signal Failure - TCM" 포함
	//    - change: severity가 critical → cleared 로 변경된 경우
	isCriticalTCM := record.Severity == "critical" && strings.Contains(record.AlarmName, "Server Signal Failure - TCM")
	isClearedFromCritical := record.Severity == "cleared" && strings.Contains(record.ChangedFields, "severity: critical → cleared")
	shouldSendExternal := isCriticalTCM || isClearedFromCritical

	if shouldSendExternal {
		// 외부 API 전송 (실패 시 최대 externalMaxRetries회 재전송)
		// 시도마다 로그를 한 줄씩 남긴다. 재전송으로 성공해도 실패한 시도는 기록에 남는다.
		maxAttempts := appConfig.externalMaxRetries + 1
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			startTime := time.Now()
			statusCode, respMsg, err := saveToExternalAPI(record)
			elapsed := time.Since(startTime)

			logEntry := fmt.Sprintf("[외부API] 시간: %s | Severity: %s | AlarmName: %s | 상태: %d | 소요: %v | 시도: %d/%d | ",
				time.Now().Format("2006/01/02 15:04:05"), record.Severity, record.AlarmName, statusCode, elapsed.Round(time.Millisecond), attempt, maxAttempts)

			willRetry := err != nil && attempt < maxAttempts
			if err != nil {
				logEntry += fmt.Sprintf("결과: 실패 | 메시지: %v", err)
				if willRetry {
					logEntry += " | 재전송 예정"
					log.Printf("외부 API 전송 실패 (시도 %d/%d, 재전송 예정): %v", attempt, maxAttempts, err)
				} else {
					logEntry += fmt.Sprintf(" | 최종 실패 | ObjectID: %s", record.ObjectID)
					log.Printf("외부 API 전송 최종 실패 (시도 %d/%d, ObjectID: %s): %v", attempt, maxAttempts, record.ObjectID, err)
				}
			} else {
				logEntry += fmt.Sprintf("결과: 성공 | 응답: %s", respMsg)
				log.Printf("외부 API 전송 성공 (Severity: %s, AlarmName: %s, 소요: %v, 시도: %d/%d)", record.Severity, record.AlarmName, elapsed.Round(time.Millisecond), attempt, maxAttempts)
			}

			if logFileHandle != nil {
				logFileHandle.WriteString(logEntry + "\n")
			}

			if !willRetry {
				break
			}
			time.Sleep(time.Duration(attempt) * appConfig.externalRetryDelay)
		}

		// 재수집 스크립트 실행
		log.Printf("Critical + Server Signal Failure - TCM 감지 - 재수집 스크립트 실행...")
		if err := triggerAutomationExamination(); err != nil {
			log.Printf("재수집 스크립트 실행 오류: %v", err)
		} else {
			log.Printf("재수집 스크립트 실행 완료")
		}
	}

	// 6. Pretty print
	var jsonData interface{}
	if err := json.Unmarshal(msg.Value, &jsonData); err == nil {
		prettyJSON, _ := json.MarshalIndent(jsonData, "", "  ")
		fmt.Println(string(prettyJSON))
	}
	log.Println("========================================")
}

func saveToPocketBase(record AlarmRecord) error {
	jsonData, err := json.Marshal(record)
	if err != nil {
		return err
	}

	resp, err := http.Post(
		appConfig.pocketBaseURL+"/api/collections/alarms/records",
		"application/json",
		bytes.NewBuffer(jsonData),
	)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

// 외부 Java API로 전송 (HTTPS, TLS 검증 비활성화)
func saveToExternalAPI(record AlarmRecord) (int, string, error) {
	jsonData, err := json.Marshal(record)
	if err != nil {
		return 0, "", err
	}

	log.Printf("[외부API-DEBUG] URL: %s/sdn/v1/ipl/alarms/", appConfig.externalAPIURL)
	log.Printf("[외부API-DEBUG] Payload: %s", string(jsonData))

	req, err := http.NewRequest("POST", appConfig.externalAPIURL+"/sdn/v1/ipl/alarms/", bytes.NewBuffer(jsonData))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "NSP-Fault-Consumer/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	respMsg := string(body)
	if len(respMsg) > 200 {
		respMsg = respMsg[:200] + "..."
	}

	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return resp.StatusCode, respMsg, fmt.Errorf("status %d: %s", resp.StatusCode, respMsg)
	}

	return resp.StatusCode, respMsg, nil
}

// 재수집 스크립트 실행 (critical 알람 시)
func triggerAutomationExamination() error {
	automationMutex.Lock()

	// 동시 실행 방지
	if automationRunning {
		automationMutex.Unlock()
		return fmt.Errorf("이미 실행 중 - 스킵")
	}

	// 쓰로틀링: 마지막 실행 후 3분 이내면 스킵
	if time.Since(lastAutomationTime) < automationCooldown {
		remaining := automationCooldown - time.Since(lastAutomationTime)
		automationMutex.Unlock()
		return fmt.Errorf("쿨다운 중 (남은 시간: %v) - 스킵", remaining.Round(time.Second))
	}

	automationRunning = true
	automationMutex.Unlock()

	// 완료 시 플래그 해제 및 시간 기록
	defer func() {
		automationMutex.Lock()
		automationRunning = false
		lastAutomationTime = time.Now()
		automationMutex.Unlock()
	}()

	// 1. 로그인
	loginURL := appConfig.automationBaseURL + "/auth-api/api/v2/portal/login"
	loginPayload := map[string]string{
		"username": appConfig.automationUsername,
		"password": appConfig.automationPassword,
	}
	jsonPayload, _ := json.Marshal(loginPayload)

	req, _ := http.NewRequest("POST", loginURL, bytes.NewBuffer(jsonPayload))
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("로그인 요청 실패: %v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var loginResp AutomationLoginResponse
	if err := json.Unmarshal(body, &loginResp); err != nil {
		return fmt.Errorf("로그인 응답 파싱 실패: %v", err)
	}

	if loginResp.Status != 200 {
		return fmt.Errorf("로그인 실패: %s", loginResp.Message)
	}

	authToken := loginResp.Content.Token
	log.Printf("Automation API 로그인 성공")

	// 2. Examination 실행
	examURL := appConfig.automationBaseURL + "/api/automation/v1/examinations/" + appConfig.examinationID + "/start"
	req, _ = http.NewRequest("POST", examURL, bytes.NewBuffer([]byte("{}")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", authToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("Examination 요청 실패: %v", err)
	}
	defer resp.Body.Close()

	examBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return fmt.Errorf("Examination 실패 (status %d): %s", resp.StatusCode, string(examBody))
	}
	log.Printf("Examination 실행 완료 (status: %d)", resp.StatusCode)

	// 3. 로그아웃
	logoutURL := appConfig.automationBaseURL + "/auth-api/api/v2/portal/logout"
	req, _ = http.NewRequest("GET", logoutURL, nil)
	req.Header.Set("Authorization", authToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		log.Printf("로그아웃 요청 실패 (무시): %v", err)
	} else {
		resp.Body.Close()
		log.Printf("Automation API 로그아웃 완료")
	}

	return nil
}
