# Kafka 프로젝트 - Kafka & Docker 가이드 (강사용)

이 문서는 Kafka의 개념과 Docker 환경 설정에 대한 강사용 가이드입니다.

> **참고:** Java와 Spring 관련 내용은 `JAVA_SPRING_GUIDE.md` 파일을 참조하세요.

---

## 📁 `docker-compose.yml` - Kafka 환경 설정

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

## 🔄 전체 데이터 흐름

### Producer → Kafka → Consumer 흐름

```
1. 클라이언트 (curl/Postman)
   ↓ POST /api/messages {"content": "Hello"}
   
2. Spring Boot 애플리케이션 (ProducerController)
   ↓ Message 객체 생성
   
3. Kafka Producer
   ↓ 메시지 전송
   
4. Kafka Broker (Topic: demo-topic)
   ↓ 메시지 저장 (파티션에 분산)
   
5. Kafka Consumer
   ↓ 메시지 수신
   
6. 비즈니스 로직 처리
   (로그 출력, DB 저장 등)
```

---

## 🎓 학생들에게 강조할 핵심 Kafka 개념

### 1. **비동기 메시징의 장점**
- Producer와 Consumer가 독립적으로 동작
- 시스템 간 결합도 감소
- 부하 분산 및 확장성 향상

### 2. **Kafka의 핵심 개념**
- **Topic**: 메시지 카테고리 (데이터베이스의 테이블과 유사)
- **Partition**: 병렬 처리 단위 (Topic을 분할)
- **Consumer Group**: 부하 분산 (같은 그룹의 Consumer들이 파티션을 나눠서 처리)
- **Offset**: 읽은 위치 추적 (각 파티션에서 Consumer가 읽은 마지막 위치)
- **Replica**: 데이터 복제본 (장애 대비)

### 3. **KRaft 모드**
- Kafka 2.8.0부터 도입된 새로운 합의 프로토콜
- Zookeeper 없이 Kafka 자체적으로 메타데이터 관리
- 더 간단한 아키텍처와 향상된 성능
- Kafka의 미래 방향 (Zookeeper는 deprecated 예정)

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
