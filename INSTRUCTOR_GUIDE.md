# Kafka 프로젝트 - 각 파일의 역할 설명 (강사용 가이드)

이 문서는 학생들에게 각 파일과 코드가 어떤 역할을 하는지 설명하기 위한 강사용 가이드입니다.

---

## 📁 프로젝트 구조 개요

```
kafka-mini-project/
├── build.gradle                    # 프로젝트 빌드 설정
├── settings.gradle                 # 프로젝트 이름 설정
├── gradlew                         # Gradle 실행 스크립트 (Unix/Mac)
├── docker-compose.yml              # Kafka 로컬 환경 설정
├── src/main/
│   ├── java/com/example/kafka/
│   │   ├── KafkaApplication.java           # 메인 애플리케이션
│   │   ├── config/KafkaConfig.java         # Kafka 설정
│   │   ├── model/Message.java              # 데이터 모델
│   │   ├── producer/
│   │   │   ├── KafkaProducer.java          # 메시지 전송 로직
│   │   │   └── ProducerController.java     # REST API
│   │   └── consumer/KafkaConsumer.java     # 메시지 수신 로직
│   └── resources/application.yml           # 애플리케이션 설정
└── README.md                       # 프로젝트 문서
```

---

## 🔧 빌드 및 설정 파일

### 1. `build.gradle` - 프로젝트 빌드 설정

**역할:** 프로젝트에 필요한 라이브러리(의존성)를 정의하고 빌드 방법을 설정합니다.

**주요 내용:**
```gradle
plugins {
    id 'org.springframework.boot' version '3.2.0'  // Spring Boot 플러그인
}

dependencies {
    implementation 'org.springframework.kafka:spring-kafka'  // Kafka 라이브러리
    implementation 'org.projectlombok:lombok'                // 코드 자동 생성
}
```

**학생에게 설명할 포인트:**
- Maven/Gradle은 Java 프로젝트의 "패키지 매니저"입니다 (npm과 유사)
- `dependencies` 섹션에 필요한 라이브러리를 추가하면 자동으로 다운로드됩니다
- `spring-kafka`가 Kafka와 통신하는 핵심 라이브러리입니다

---

### 2. `application.yml` - 애플리케이션 설정

**역할:** Kafka 연결 정보와 Producer/Consumer 동작 방식을 설정합니다.

**주요 설정 설명:**

#### Kafka 브로커 주소
```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
```
- Kafka 서버의 주소를 지정합니다
- `localhost:9092`는 로컬에서 실행 중인 Kafka를 의미합니다

#### Producer 설정
```yaml
producer:
  key-serializer: StringSerializer
  value-serializer: JsonSerializer
  acks: all
```
- **Serializer**: Java 객체를 네트워크로 전송 가능한 형태(JSON)로 변환
- **acks: all**: 모든 복제본이 메시지를 받을 때까지 대기 (데이터 안정성 최대화)

#### Consumer 설정
```yaml
consumer:
  group-id: kafka-consumer-group
  auto-offset-reset: earliest
```
- **group-id**: Consumer 그룹 식별자 (같은 그룹은 메시지를 분산 처리)
- **auto-offset-reset: earliest**: 처음 시작할 때 Topic의 처음부터 읽기

**학생에게 설명할 포인트:**
- 설정 파일을 통해 코드 변경 없이 동작을 조정할 수 있습니다
- Serializer/Deserializer는 데이터 형식 변환을 담당합니다
- Consumer 그룹은 부하 분산의 핵심 개념입니다

---

### 3. `docker-compose.yml` - Kafka 환경 설정

**역할:** 로컬에서 Kafka를 KRaft 모드로 Docker 컨테이너로 실행합니다.

**KRaft 모드란?**
- Kafka 2.8.0부터 도입된 새로운 합의 프로토콜
- Zookeeper 없이 Kafka 자체적으로 메타데이터 관리
- 더 간단한 아키텍처와 향상된 성능

**구성 요소:**

#### Kafka Broker (KRaft 모드)
```yaml
kafka:
  image: confluentinc/cp-kafka:7.5.0
  ports:
    - "9092:9092"  # 브로커 포트
    - "9093:9093"  # 컨트롤러 포트
  environment:
    KAFKA_PROCESS_ROLES: 'broker,controller'  # 브로커와 컨트롤러 역할 동시 수행
    KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka:9093'  # 컨트롤러 쿼럼
```

**주요 설정:**
- **KAFKA_NODE_ID**: 노드 고유 식별자
- **KAFKA_PROCESS_ROLES**: 이 노드의 역할 (broker, controller, 또는 둘 다)
- **KAFKA_CONTROLLER_QUORUM_VOTERS**: 컨트롤러 쿼럼 투표자 목록
- **CLUSTER_ID**: KRaft 클러스터 고유 ID

**학생에게 설명할 포인트:**
- KRaft는 Kafka의 미래 방향입니다 (Zookeeper는 deprecated 예정)
- 단일 노드 개발 환경에서는 하나의 컨테이너가 브로커와 컨트롤러 역할을 모두 수행합니다
- `docker-compose up`으로 Kafka를 한 번에 시작할 수 있습니다
- Zookeeper가 없어 아키텍처가 더 단순해졌습니다

---

## 💻 Java 코드 파일

### 4. `KafkaApplication.java` - 메인 애플리케이션

**역할:** Spring Boot 애플리케이션의 시작점입니다.

```java
@SpringBootApplication
public class KafkaApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaApplication.class, args);
    }
}
```

**학생에게 설명할 포인트:**
- `@SpringBootApplication`은 Spring의 "마법"을 활성화하는 어노테이션입니다
- 자동 설정, 컴포넌트 스캔, 설정 클래스 기능을 모두 포함합니다
- `main` 메서드가 프로그램의 진입점입니다

---

### 5. `Message.java` - 데이터 모델

**역할:** Kafka를 통해 주고받을 데이터의 구조를 정의합니다.

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Message {
    private String id;
    private String content;
    private LocalDateTime timestamp;
}
```

**Lombok 어노테이션 설명:**
- `@Data`: getter, setter, toString 등을 자동 생성
- `@NoArgsConstructor`: 기본 생성자 (JSON 역직렬화에 필요)
- `@AllArgsConstructor`: 모든 필드를 받는 생성자

**학생에게 설명할 포인트:**
- 이 클래스는 "DTO (Data Transfer Object)"입니다
- Producer와 Consumer 간에 주고받는 데이터 형식을 정의합니다
- Lombok을 사용하면 반복적인 코드(getter/setter)를 줄일 수 있습니다

---

### 6. `KafkaConfig.java` - Kafka 설정 클래스

**역할:** Kafka Topic을 자동으로 생성합니다.

```java
@Configuration
public class KafkaConfig {
    public static final String TOPIC_NAME = "demo-topic";
    
    @Bean
    public NewTopic demoTopic() {
        return TopicBuilder.name(TOPIC_NAME)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
```

**주요 개념:**
- **Topic**: 메시지를 분류하는 카테고리 (데이터베이스의 테이블과 유사)
- **Partition**: Topic을 분할한 단위 (병렬 처리 가능)
- **Replica**: 데이터 복제본 (장애 대비)

**학생에게 설명할 포인트:**
- `@Configuration`은 이 클래스가 설정을 담당함을 나타냅니다
- `@Bean`은 Spring이 관리하는 객체를 생성합니다
- 애플리케이션 시작 시 자동으로 Topic이 생성됩니다 (이미 있으면 무시)

---

### 7. `KafkaProducer.java` - 메시지 전송 서비스

**역할:** 메시지를 Kafka Topic으로 전송합니다.

```java
@Service
@RequiredArgsConstructor
public class KafkaProducer {
    private final KafkaTemplate<String, Message> kafkaTemplate;
    
    public void sendMessage(Message message) {
        CompletableFuture<SendResult<String, Message>> future = 
            kafkaTemplate.send(TOPIC_NAME, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Message sent successfully");
            } else {
                log.error("Failed to send message");
            }
        });
    }
}
```

**주요 개념:**
- **KafkaTemplate**: Spring Kafka에서 제공하는 메시지 전송 템플릿
- **비동기 처리**: `send()`는 즉시 반환하고, 결과는 나중에 처리됩니다
- **CompletableFuture**: 비동기 작업의 결과를 나타냅니다

**학생에게 설명할 포인트:**
- `@Service`는 비즈니스 로직을 담당하는 클래스임을 나타냅니다
- Kafka 전송은 비동기로 처리되어 성능이 좋습니다
- `whenComplete()`로 전송 성공/실패를 처리합니다

---

### 8. `ProducerController.java` - REST API 컨트롤러

**역할:** HTTP 요청을 받아 Kafka로 메시지를 전송합니다.

```java
@RestController
@RequestMapping("/api/messages")
public class ProducerController {
    private final KafkaProducer kafkaProducer;
    
    @PostMapping
    public ResponseEntity<Message> sendMessage(@RequestBody MessageRequest request) {
        Message message = new Message(
            UUID.randomUUID().toString(),
            request.getContent(),
            LocalDateTime.now()
        );
        kafkaProducer.sendMessage(message);
        return ResponseEntity.ok(message);
    }
}
```

**동작 흐름:**
1. 클라이언트가 `POST /api/messages`로 JSON 전송
2. `@RequestBody`가 JSON을 `MessageRequest` 객체로 변환
3. `Message` 객체 생성 (ID와 timestamp 자동 설정)
4. `KafkaProducer`를 통해 Kafka로 전송
5. 생성된 메시지를 클라이언트에게 반환

**학생에게 설명할 포인트:**
- `@RestController`는 REST API를 만드는 컨트롤러입니다
- `@PostMapping`은 HTTP POST 요청을 처리합니다
- `@RequestBody`는 HTTP 요청 본문을 Java 객체로 변환합니다
- 이 API를 통해 외부에서 Kafka로 메시지를 보낼 수 있습니다

---

### 9. `KafkaConsumer.java` - 메시지 수신 서비스

**역할:** Kafka Topic에서 메시지를 수신하여 처리합니다.

```java
@Service
@Slf4j
public class KafkaConsumer {
    @KafkaListener(topics = TOPIC_NAME, groupId = "kafka-consumer-group")
    public void consume(Message message) {
        log.info("📨 Consumed message: {}", message);
        // 여기에 비즈니스 로직 추가
    }
}
```

**주요 개념:**
- **@KafkaListener**: Kafka Topic을 구독하는 리스너
- **자동 호출**: Topic에 새 메시지가 도착하면 자동으로 이 메서드 실행
- **자동 역직렬화**: JSON이 자동으로 `Message` 객체로 변환됨

**학생에게 설명할 포인트:**
- `@KafkaListener`는 "이벤트 리스너"입니다
- 메시지가 도착하면 Spring이 자동으로 이 메서드를 호출합니다
- 실무에서는 여기서 데이터베이스 저장, 알림 전송 등을 수행합니다

---

## 🔄 전체 데이터 흐름

### Producer → Kafka → Consumer 흐름

```
1. 클라이언트 (curl/Postman)
   ↓ POST /api/messages {"content": "Hello"}
   
2. ProducerController
   ↓ Message 객체 생성
   
3. KafkaProducer
   ↓ kafkaTemplate.send()
   
4. Kafka Broker (Topic: demo-topic)
   ↓ 메시지 저장
   
5. KafkaConsumer
   ↓ @KafkaListener가 자동 수신
   
6. 비즈니스 로직 처리
   (로그 출력, DB 저장 등)
```

---

## 🎓 학생들에게 강조할 핵심 개념

### 1. **비동기 메시징의 장점**
- Producer와 Consumer가 독립적으로 동작
- 시스템 간 결합도 감소
- 부하 분산 및 확장성 향상

### 2. **Kafka의 핵심 개념**
- **Topic**: 메시지 카테고리
- **Partition**: 병렬 처리 단위
- **Consumer Group**: 부하 분산
- **Offset**: 읽은 위치 추적

### 3. **Spring의 추상화**
- `KafkaTemplate`: 메시지 전송 간소화
- `@KafkaListener`: 메시지 수신 간소화
- 자동 직렬화/역직렬화

### 4. **실무 활용 사례**
- 주문 처리 시스템 (주문 → 결제 → 배송)
- 로그 수집 및 분석
- 실시간 알림 시스템
- 마이크로서비스 간 통신

---

## 🧪 실습 시나리오

### 시나리오 1: 기본 메시지 전송
```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"content": "첫 번째 메시지"}'
```

### 시나리오 2: 여러 메시지 연속 전송
```bash
for i in {1..10}; do
  curl -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d "{\"content\": \"메시지 $i\"}"
done
```

### 시나리오 3: Consumer 로그 관찰
- 애플리케이션 콘솔에서 메시지가 순서대로 수신되는지 확인
- Offset이 증가하는 것을 관찰

---

## 📝 학생 과제 아이디어

1. **메시지 타입 추가**: 우선순위 필드를 추가하고 높은 우선순위 메시지를 먼저 처리
2. **에러 처리**: Consumer에서 예외 발생 시 재시도 로직 구현
3. **다중 Consumer**: 같은 그룹에 여러 Consumer를 추가하여 부하 분산 확인
4. **메시지 필터링**: 특정 조건의 메시지만 처리하도록 Consumer 수정
5. **Dead Letter Queue**: 처리 실패한 메시지를 별도 Topic으로 전송

---

이 가이드를 활용하여 학생들에게 각 파일과 코드의 역할을 명확히 설명해주세요!
