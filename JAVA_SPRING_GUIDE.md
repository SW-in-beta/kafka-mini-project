# Kafka 프로젝트 - Java & Spring 가이드

이 문서는 INSTRUCTOR_GUIDE.md에서 Java와 Spring 관련 내용만 추출한 문서입니다.

---

## 📁 Java 프로젝트 구조

```
src/main/
├── java/com/example/kafka/
│   ├── KafkaApplication.java           # 메인 애플리케이션
│   ├── config/KafkaConfig.java         # Kafka 설정
│   ├── model/Message.java              # 데이터 모델
│   ├── producer/
│   │   ├── KafkaProducer.java          # 메시지 전송 로직
│   │   └── ProducerController.java     # REST API
│   └── consumer/KafkaConsumer.java     # 메시지 수신 로직
└── resources/application.yml           # 애플리케이션 설정
```

---

## 🔧 빌드 및 설정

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

**설명 포인트:**
- Maven/Gradle은 Java 프로젝트의 "패키지 매니저"입니다
- `dependencies` 섹션에 필요한 라이브러리를 추가하면 자동으로 다운로드됩니다
- `spring-kafka`가 Kafka와 통신하는 핵심 라이브러리입니다

---

### 2. `application.yml` - Spring 애플리케이션 설정

**역할:** Kafka 연결 정보와 Producer/Consumer 동작 방식을 설정합니다.

#### Kafka 브로커 주소
```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
```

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
- **group-id**: Consumer 그룹 식별자
- **auto-offset-reset: earliest**: 처음 시작할 때 Topic의 처음부터 읽기

---

## 💻 Java 코드 파일

### 3. `KafkaApplication.java` - 메인 애플리케이션

**역할:** Spring Boot 애플리케이션의 시작점입니다.

```java
@SpringBootApplication
public class KafkaApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaApplication.class, args);
    }
}
```

**설명 포인트:**
- `@SpringBootApplication`은 Spring의 자동 설정을 활성화하는 어노테이션입니다
- 자동 설정, 컴포넌트 스캔, 설정 클래스 기능을 모두 포함합니다

---

### 4. `Message.java` - 데이터 모델 (DTO)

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

**Lombok 어노테이션:**
- `@Data`: getter, setter, toString 등을 자동 생성
- `@NoArgsConstructor`: 기본 생성자 (JSON 역직렬화에 필요)
- `@AllArgsConstructor`: 모든 필드를 받는 생성자

**DTO (Data Transfer Object)란?**
- 계층 간 데이터 교환을 위해 사용하는 객체
- 로직을 가지지 않고 순수한 데이터만 가짐
- Producer와 Consumer 간에 주고받는 메시지 형식을 정의

---

### 5. `KafkaConfig.java` - Kafka 설정 클래스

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
- **Topic**: 메시지를 분류하는 카테고리
- **Partition**: Topic을 분할한 단위 (병렬 처리 가능)
- **Replica**: 데이터 복제본 (장애 대비)

#### Spring Kafka의 표준 방식

**네, 이것은 Spring Kafka의 공식 권장 패턴입니다.**

- `@Configuration` + `@Bean` 패턴은 Spring의 Java-based Configuration 방식
- Spring Kafka 공식 문서에서 권장하는 표준 접근법

#### Bean으로 등록하는 이유

**서버 시작 시 자동으로 토픽을 생성(또는 확인)하기 위함입니다.**

**동작 메커니즘:**
1. Spring Boot 시작 시 `@Configuration` 클래스 스캔
2. `@Bean` 메서드를 실행하여 `NewTopic` 객체 생성
3. Spring Kafka의 `KafkaAdmin`이 자동으로 이 Bean을 감지
4. Kafka 브로커에 연결하여 토픽 생성 시도
5. **이미 존재하면 무시** (멱등성 보장)

#### 여러 토픽 생성 패턴

**패턴 1: 단일 Config 클래스에 여러 Bean**
```java
@Configuration
public class KafkaConfig {
    
    public static final String DEMO_TOPIC = "demo-topic";
    public static final String ORDER_TOPIC = "order-topic";
    
    @Bean
    public NewTopic demoTopic() {
        return TopicBuilder.name(DEMO_TOPIC)
                .partitions(1)
                .replicas(1)
                .build();
    }
    
    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name(ORDER_TOPIC)
                .partitions(3)
                .replicas(2)
                .build();
    }
}
```

**패턴 2: 도메인별로 Config 클래스 분리**
```java
@Configuration
public class OrderTopicConfig {
    @Bean
    public NewTopic orderCreatedTopic() { ... }
}

@Configuration
public class NotificationTopicConfig {
    @Bean
    public NewTopic emailNotificationTopic() { ... }
}
```

---

### 6. `KafkaProducer.java` - 메시지 전송 서비스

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

#### Lombok 생성자 어노테이션

**`@RequiredArgsConstructor`**
- **역할**: `final` 필드만을 매개변수로 받는 생성자를 자동 생성
- **사용 이유**: Spring의 생성자 주입(Constructor Injection) 패턴에 최적화

```java
// Lombok이 컴파일 시 생성하는 코드:
public KafkaProducer(KafkaTemplate<String, Message> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
}
```

| 어노테이션 | 생성되는 생성자 | 주요 사용처 |
|-----------|----------------|------------|
| `@RequiredArgsConstructor` | `final` 필드만 | Spring 의존성 주입 |
| `@AllArgsConstructor` | 모든 필드 | 객체 생성 편의성 |
| `@NoArgsConstructor` | 매개변수 없음 | JSON 역직렬화 |

#### Spring의 Bean 생성 및 의존성 주입

**전체 과정:**

```
1. Spring Boot 애플리케이션 시작
   ↓
2. application.yml 로드
   ↓
3. KafkaAutoConfiguration 실행 (자동 설정)
   - ProducerFactory Bean 생성
   - KafkaTemplate Bean 생성 ✅
   ↓
4. 컴포넌트 스캔
   - @Service 어노테이션이 있는 KafkaProducer 발견
   ↓
5. KafkaProducer Bean 생성 시도
   - 생성자 확인: KafkaTemplate<String, Message> 필요
   - Spring 컨테이너에서 KafkaTemplate Bean 찾기
   ↓
6. 의존성 주입 (Dependency Injection)
   new KafkaProducer(kafkaTemplate)
   ↓
7. KafkaProducer Bean 생성 완료! (싱글톤)
```

**KafkaTemplate은 어디서 오는가?**

Spring Boot의 `spring-kafka` 라이브러리에 포함된 **자동 설정 클래스**가 자동으로 생성합니다.

**생성자 주입의 장점:**
- ✅ **불변성**: `final` 사용으로 한 번 주입되면 변경 불가
- ✅ **필수 의존성**: 반드시 주입되어야 함 (null 불가)
- ✅ **명확성**: 의존성을 명시적으로 표현

**다른 주입 방식과 비교:**

| 방식 | 코드 | 장점 | 단점 |
|------|------|------|------|
| **생성자 주입** (권장) | `@RequiredArgsConstructor` | final 사용 가능, 불변성, 테스트 용이 | - |
| **필드 주입** | `@Autowired private KafkaTemplate` | 코드 간결 | final 불가, 테스트 어려움 |
| **Setter 주입** | `@Autowired setKafkaTemplate()` | 선택적 의존성 | final 불가, 의존성 불명확 |

#### @Value 어노테이션

**`@Value`는 application.yml의 설정 값을 필드에 주입하는 어노테이션입니다.**

```java
@Value("${kafka.topic.default:demo-topic}")
private String defaultTopic;
```

**문법:**
- `${...}`: SpEL(Spring Expression Language) 표현식
- `kafka.topic.default`: application.yml에서 찾을 속성 경로
- `:demo-topic`: 속성이 없을 때 사용할 기본값

**장점:**
1. **설정 외부화**: 코드 변경 없이 설정 파일만 수정
2. **환경별 설정**: dev, staging, prod 환경마다 다른 값 사용
3. **하드코딩 방지**: 매직 넘버나 문자열을 코드에 직접 쓰지 않음

#### 메서드 오버로딩을 통한 유연성

```java
@Service
public class KafkaProducer {
    
    @Value("${kafka.topic.default:demo-topic}")
    private String defaultTopic;
    
    // 1. 기본 Topic 사용
    public void sendMessage(Message message) {
        sendMessage(defaultTopic, null, message);
    }
    
    // 2. Topic 지정
    public void sendMessage(String topic, Message message) {
        sendMessage(topic, null, message);
    }
    
    // 3. Topic + Key 지정
    public void sendMessage(String topic, String key, Message message) {
        kafkaTemplate.send(topic, key, message);
    }
}
```

#### KafkaTemplate의 제네릭 타입

**`KafkaTemplate<String, Message>`에서 String은 Key의 "타입"입니다!**

```java
KafkaTemplate<String, Message> kafkaTemplate;
//            ^^^^^^  ^^^^^^^
//            Key 타입  Value 타입 (타입만 정의!)
```

**중요:** 제네릭 타입은 **"Key와 Value의 타입"만 정의**합니다. 실제 Key 값은 포함되어 있지 않습니다!

**비유:**
```java
// 이것은 "택배 상자의 규격"을 정의
KafkaTemplate<String, Message> kafkaTemplate;

// 실제 택배를 보낼 때는 "주소(Key)"와 "내용물(Value)"을 넣어야 함
kafkaTemplate.send("topic", "user-123", message);
```

**제네릭 타입의 역할 = 타입 안전성:**
```java
// ✅ 올바른 사용
kafkaTemplate.send("topic", "user-123", message);

// ❌ 컴파일 에러
kafkaTemplate.send("topic", 123, message);  // Integer는 String이 아님
```

**Topic과 Key는 send() 메서드에서 지정:**

```java
// 방법 1: Key 없이 전송 (Key = null)
kafkaTemplate.send("demo-topic", message);

// 방법 2: Key와 함께 전송 (권장)
kafkaTemplate.send("demo-topic", "user-123", message);
//                 ^^^^^^^^^^^  ^^^^^^^^^^  ^^^^^^^
//                 Topic        Key         Value
```

**Key의 역할:**

| Key 값 | 파티션 결정 방식 | 순서 보장 |
|--------|-----------------|----------|
| **null** | 라운드로빈 (랜덤) | ❌ 보장 안됨 |
| **"user-123"** | `hash(key) % partition_count` | ✅ 같은 Key는 같은 파티션 |

#### CompletableFuture와 acks 설정

**CompletableFuture가 complete되는 시점은 acks 설정에 따라 달라집니다!**

**`acks = 0` (Fire and Forget)**
- **Complete 시점**: 네트워크 버퍼에 쓰자마자
- **장점**: 가장 빠름 (1ms 이내)
- **단점**: 메시지 손실 가능

**`acks = 1` (Leader Acknowledgment)**
- **Complete 시점**: Leader 브로커가 메시지를 저장하고 ACK를 보낸 후 (10-50ms)
- **장점**: 적당한 성능과 안정성
- **단점**: Leader 장애 시 데이터 손실 가능

**`acks = all` (All Replicas)**
- **Complete 시점**: Leader와 모든 ISR이 메시지를 저장한 후 (50-200ms)
- **장점**: 데이터 손실 방지 (최고 안정성)
- **단점**: 가장 느림

| acks | 속도 | 안정성 | 사용 사례 |
|------|------|--------|----------|
| **0** | ⚡⚡⚡ 매우 빠름 | ⚠️ 낮음 | 로그, 메트릭 |
| **1** | ⚡⚡ 빠름 | ⚠️⚠️ 중간 | 일반적인 이벤트 |
| **all** | ⚡ 느림 | ✅✅✅ 높음 | 금융 거래, 주문 |

---

### 7. `ProducerController.java` - REST API 컨트롤러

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

#### @RequestBody의 동작 원리

**Spring MVC의 HttpMessageConverter가 HTTP Body의 JSON을 Java 객체로 자동 변환합니다!**

**전체 과정:**
```
1. 클라이언트가 HTTP POST 요청 전송
   POST /api/messages
   Content-Type: application/json
   Body: {"content": "Hello Kafka!"}
   ↓
2. Spring MVC의 DispatcherServlet이 요청 수신
   ↓
3. @RequestBody 어노테이션 발견
   ↓
4. HttpMessageConverter 선택
   - Content-Type이 application/json
   - → MappingJackson2HttpMessageConverter 선택
   ↓
5. Jackson이 JSON → Java 객체 변환
   ↓
6. 변환된 객체를 메서드 파라미터로 전달
```

**Jackson의 역직렬화 과정:**
```java
// 1. JSON 문자열
String json = "{\"content\": \"Hello Kafka!\"}";

// 2. Jackson ObjectMapper가 변환
ObjectMapper mapper = new ObjectMapper();
MessageRequest request = mapper.readValue(json, MessageRequest.class);

// 3. 내부 동작
// 3-1. 기본 생성자 호출 (NoArgsConstructor 필요!)
MessageRequest request = new MessageRequest();

// 3-2. JSON의 키와 일치하는 setter 호출
request.setContent("Hello Kafka!");
```

**MessageRequest에 필요한 것:**
```java
// Lombok으로 간소화 (권장)
@Data
@NoArgsConstructor
public static class MessageRequest {
    private String content;
}
```

**@RequestBody vs 다른 어노테이션:**

| 어노테이션 | 데이터 위치 | 예시 | 사용 시나리오 |
|-----------|------------|------|--------------|
| `@RequestBody` | HTTP Body | `{"content": "Hello"}` | POST/PUT 요청 |
| `@RequestParam` | Query String | `?content=Hello` | GET 요청 파라미터 |
| `@PathVariable` | URL Path | `/messages/123` | RESTful URL |
| `@RequestHeader` | HTTP Header | `Authorization: Bearer ...` | 인증 토큰 |

#### Message ID의 역할

**실무에서는 매우 중요합니다!**

**ID의 주요 역할:**

**1. 메시지 추적 (Tracing)**
```java
log.info("Message [{}] sent successfully", message.getId());
```

**2. 멱등성 보장 (Idempotency)** ⭐⭐⭐⭐⭐
```java
@Service
public class KafkaConsumer {
    private Set<String> processedIds = new HashSet<>();
    
    @KafkaListener(topics = "demo-topic")
    public void consume(Message message) {
        if (processedIds.contains(message.getId())) {
            log.warn("Duplicate message, skipping");
            return;
        }
        processMessage(message);
        processedIds.add(message.getId());
    }
}
```

**3. 데이터베이스 저장**
```java
entity.setId(message.getId());  // Primary Key로 사용
repository.save(entity);
```

**UUID의 장단점:**

| 장점 | 단점 |
|------|------|
| ✅ 전역 고유성 | ❌ 길이가 김 (36자) |
| ✅ 분산 환경에서 안전 | ❌ 가독성 낮음 |
| ✅ 예측 불가 (보안) | ❌ 시간순 정렬 불가 |

---

### 8. `KafkaConsumer.java` - 메시지 수신 서비스

**역할:** Kafka Topic에서 메시지를 수신하여 처리합니다.

```java
@Service
@Slf4j
public class KafkaConsumer {
    @KafkaListener(
        topics = "${kafka.topic.default}",
        groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeDefaultTopic(
        @Payload Message message,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
        @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info("📨 Consumed from topic: {}, partition: {}, offset: {}", 
                 topic, partition, offset);
        processDefaultMessage(message);
    }
}
```

**주요 개념:**
- **@KafkaListener**: Kafka Topic을 구독하는 리스너
- **자동 호출**: Topic에 새 메시지가 도착하면 자동으로 이 메서드 실행
- **자동 역직렬화**: JSON이 자동으로 `Message` 객체로 변환

#### 실무 패턴 1: 동적 토픽 구독

```java
// ✅ 동적 구독 (권장)
@KafkaListener(
    topics = "${kafka.topic.default}",
    groupId = "${spring.kafka.consumer.group-id}"
)
public void consumeDefaultTopic(@Payload Message message) { ... }
```

**장점:**
- 설정 파일만 변경하면 다른 토픽 구독 가능
- 환경별(dev, prod)로 다른 토픽 사용 가능

#### 실무 패턴 2: 토픽별 리스너 분리

```java
@Service
@Slf4j
public class KafkaConsumer {
    
    // 1. 기본 토픽 리스너
    @KafkaListener(topics = "${kafka.topic.default}")
    public void consumeDefaultTopic(@Payload Message message) {
        processDefaultMessage(message);
    }
    
    // 2. 주문 토픽 리스너
    @KafkaListener(topics = "order-topic", autoStartup = "false")
    public void consumeOrderTopic(@Payload Message message) {
        processOrderMessage(message);
    }
    
    // 3. 패턴 매칭으로 여러 토픽 동시 구독
    @KafkaListener(topicPattern = "log-.*", autoStartup = "false")
    public void consumeLogTopics(
        @Payload Message message,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic
    ) {
        if (topic.equals("log-user")) {
            processUserLog(message);
        }
    }
}
```

#### 실무 패턴 3: 메시지 헤더 활용

```java
@KafkaListener(topics = "${kafka.topic.default}")
public void consume(
    @Payload Message message,
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp,
    @Header(KafkaHeaders.RECEIVED_KEY) String key
) {
    log.info("Received from topic: {}, partition: {}, offset: {}", 
             topic, partition, offset);
}
```

#### 실무 패턴 4: 에러 처리 및 재시도

```java
@Service
@Slf4j
public class KafkaConsumer {
    
    @KafkaListener(topics = "${kafka.topic.default}")
    public void consume(@Payload Message message) {
        try {
            processMessage(message);
        } catch (Exception e) {
            log.error("Failed to process message: {}", message.getId(), e);
            // 에러 처리 옵션:
            // 1. Dead Letter Queue로 전송
            // 2. 재시도 (Spring Retry)
            // 3. 알림 전송
        }
    }
}
```

#### 실무 패턴 5: 멱등성 보장

**Kafka는 At-least-once 전송을 보장 → 중복 가능!**

```java
@Service
public class KafkaConsumer {
    private final Set<String> processedIds = new ConcurrentHashMap<>().newKeySet();
    
    @KafkaListener(topics = "${kafka.topic.default}")
    public void consume(@Payload Message message) {
        // 중복 체크
        if (processedIds.contains(message.getId())) {
            log.warn("Duplicate message detected: {}", message.getId());
            return;
        }
        
        processMessage(message);
        processedIds.add(message.getId());
    }
}
```

**실무에서는 Redis나 DB 사용:**
```java
@Service
public class KafkaConsumer {
    private final RedisTemplate<String, String> redisTemplate;
    
    @KafkaListener(topics = "${kafka.topic.default}")
    public void consume(@Payload Message message) {
        String key = "processed:" + message.getId();
        
        if (redisTemplate.hasKey(key)) {
            return;
        }
        
        processMessage(message);
        redisTemplate.opsForValue().set(key, "true", 24, TimeUnit.HOURS);
    }
}
```

---

## 🔄 전체 데이터 흐름

### Producer → Kafka → Consumer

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
```

---

## 🎓 핵심 Spring 개념

### 1. Spring Annotations

- `@SpringBootApplication`: Spring Boot 자동 설정 활성화
- `@Configuration`: 설정 클래스 정의
- `@Bean`: Spring이 관리하는 객체 생성
- `@Service`: 비즈니스 로직 계층
- `@RestController`: REST API 컨트롤러
- `@KafkaListener`: Kafka 메시지 리스너

### 2. 의존성 주입 (Dependency Injection)

- **생성자 주입** (권장): `@RequiredArgsConstructor` + `final` 필드
- Spring이 자동으로 필요한 Bean을 찾아서 주입
- 불변성과 테스트 용이성 제공

### 3. Spring의 추상화

- `KafkaTemplate`: 메시지 전송 간소화
- `@KafkaListener`: 메시지 수신 간소화
- 자동 직렬화/역직렬화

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

---

이 가이드는 Java와 Spring 관련 내용만 포함하고 있습니다.
