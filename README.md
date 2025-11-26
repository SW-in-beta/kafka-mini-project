# Kafka Producer/Consumer 미니 프로젝트

이 프로젝트는 Spring Boot와 Apache Kafka를 사용하여 메시지 Producer와 Consumer를 구현한 학습용 프로젝트입니다.

## 프로젝트 개요

### Kafka란?
Apache Kafka는 **분산 스트리밍 플랫폼**으로, 대용량의 실시간 데이터를 처리하는 데 사용됩니다.

**주요 개념:**
- **Producer**: 메시지를 생성하여 Kafka Topic으로 전송하는 주체
- **Consumer**: Kafka Topic에서 메시지를 읽어오는 주체
- **Topic**: 메시지를 분류하는 카테고리 (데이터베이스의 테이블과 유사)
- **Broker**: Kafka 서버 (메시지를 저장하고 전달)
- **Partition**: Topic을 분할한 단위 (병렬 처리 가능)
- **KRaft**: Kafka의 새로운 합의 프로토콜 (Zookeeper 불필요)

## 🛠 기술 스택

- **Java 17+**
- **Spring Boot 3.2.0**
- **Spring Kafka**
- **Gradle 8.5**
- **Docker & Docker Compose**
- **Lombok**

## 📁 프로젝트 구조

```
kafka-mini-project/
├── src/main/java/com/example/kafka/
│   ├── KafkaApplication.java          # Spring Boot 메인 클래스
│   ├── config/
│   │   └── KafkaConfig.java           # Kafka Topic 설정
│   ├── model/
│   │   └── Message.java               # 메시지 모델
│   ├── producer/
│   │   ├── KafkaProducer.java         # 메시지 전송 서비스
│   │   └── ProducerController.java    # REST API 컨트롤러
│   └── consumer/
│       └── KafkaConsumer.java         # 메시지 수신 서비스
├── src/main/resources/
│   └── application.yml                # 애플리케이션 설정
├── docker-compose.yml                 # Kafka 브로커 (KRaft 모드) 설정 및 로컬 개발 환경 구성 (Zookeeper 불필요)
├── build.gradle                       # Gradle 빌드 설정
└── README.md
```

## 🚀 실행 방법

### 1. Kafka 환경 시작

Docker를 사용하여 Kafka를 KRaft 모드로 실행합니다:

```bash
docker-compose up -d
```

**확인:**
```bash
docker ps
```

### 2. Spring Boot 애플리케이션 실행

```bash
./gradlew bootRun
```

애플리케이션이 `http://localhost:8080`에서 실행됩니다.

### 3. 메시지 전송 (Producer)

REST API를 통해 메시지를 전송합니다:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"content": "Hello Kafka!"}'
```

### 4. 메시지 확인 (Consumer)

애플리케이션 콘솔에서 Consumer가 메시지를 수신한 로그를 확인할 수 있습니다:

```
========================================
📨 Consumed message from Kafka:
   ID: 550e8400-e29b-41d4-a716-446655440000
   Content: Hello Kafka!
   Timestamp: 2025-11-26T16:30:00
========================================
```

### 5. 종료

Kafka 환경 종료:
```bash
docker-compose down
```

## 📖 코드 설명

### Producer 흐름
1. **ProducerController**: HTTP POST 요청 수신
2. **Message 객체 생성**: ID, content, timestamp 설정
3. **KafkaProducer**: KafkaTemplate을 사용하여 메시지 전송
4. **Kafka Broker**: 메시지를 Topic에 저장

### Consumer 흐름
1. **Kafka Broker**: Topic에 새 메시지 도착
2. **KafkaConsumer**: @KafkaListener가 자동으로 메시지 수신
3. **메시지 처리**: 로그 출력 (실무에서는 DB 저장 등)

### 주요 설정 (application.yml)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092  # Kafka 브로커 주소
    producer:
      value-serializer: JsonSerializer  # JSON 직렬화
    consumer:
      group-id: kafka-consumer-group    # Consumer 그룹
      auto-offset-reset: earliest       # 처음부터 읽기
```

## 🧪 테스트 시나리오

1. **단일 메시지 전송**
   ```bash
   curl -X POST http://localhost:8080/api/messages \
     -H "Content-Type: application/json" \
     -d '{"content": "Test Message 1"}'
   ```

2. **여러 메시지 연속 전송**
   ```bash
   for i in {1..5}; do
     curl -X POST http://localhost:8080/api/messages \
       -H "Content-Type: application/json" \
       -d "{\"content\": \"Message $i\"}"
   done
   ```

3. **Consumer 로그 확인**
   - 모든 메시지가 순서대로 수신되는지 확인

## 🔍 학습 포인트

### 1. Kafka의 비동기 처리
- Producer는 메시지를 전송하고 즉시 반환 (Non-blocking)
- Consumer는 독립적으로 메시지를 처리

### 2. Consumer Group
- 같은 그룹의 Consumer들은 메시지를 분산 처리
- 부하 분산 및 확장성 확보

### 3. 직렬화/역직렬화
- Producer: Java 객체 → JSON → Kafka
- Consumer: Kafka → JSON → Java 객체

### 4. Offset 관리
- Consumer가 어디까지 읽었는지 자동으로 기록
- 재시작 시 마지막 위치부터 계속 읽기 가능

## 🐛 문제 해결

### Docker가 설치되어 있지 않은 경우
- [Docker Desktop](https://www.docker.com/products/docker-desktop) 설치 필요

### Kafka 연결 실패
```bash
# Kafka 컨테이너 상태 확인
docker ps

# Kafka 로그 확인
docker logs kafka
```

### 포트 충돌
- 9092 포트가 이미 사용 중이면 docker-compose.yml에서 포트 변경

## 📚 참고 자료

- [Apache Kafka 공식 문서](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://spring.io/projects/spring-kafka)
- [Confluent Kafka Tutorials](https://kafka-tutorials.confluent.io/)

## 📝 라이선스

이 프로젝트는 학습 목적으로 작성되었습니다.
