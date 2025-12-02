# Kafka 클러스터 확장 테스트 가이드

이 가이드는 Kafka를 단계적으로 확장하면서 클러스터 개념을 학습하는 실습 가이드입니다.

---

## 📋 학습 로드맵

```
1단계: 로컬 단일 노드 (현재 상태)
   ↓
2단계: 로컬 3-노드 클러스터
   ↓
3단계: GCP 3-인스턴스 클러스터
```

---

## 1단계: 로컬 단일 노드 (현재 상태)

### 현재 구조

```
┌─────────────────────────────────────┐
│  내 맥북                             │
│  ┌───────────────────────────┐      │
│  │  kafka 컨테이너 (1개)       │      │
│  │  포트: 9092, 9093         │      │
│  └───────────────────────────┘      │
└─────────────────────────────────────┘
```

### 현재 설정 확인

```bash
# 현재 docker-compose.yml 확인
cat docker-compose.yml
```

### 실습 항목

#### 1.1 기본 동작 확인

```bash
# 1. Kafka 시작
docker compose up -d

# 2. 컨테이너 확인
docker ps

# 3. 로그 확인
docker compose logs -f kafka

# 4. Kafka 상태 확인
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

#### 1.2 토픽 생성 및 테스트

```bash
# 토픽 생성 (복제 계수 1)
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic test-topic \
  --partitions 3 \
  --replication-factor 1

# 토픽 확인
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic test-topic

# 메시지 전송
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic test-topic

# (다른 터미널에서) 메시지 수신
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --from-beginning
```

#### 1.3 제약사항 이해

```bash
# 복제 계수 3으로 토픽 생성 시도
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic test-replicated \
  --partitions 3 \
  --replication-factor 3

# 에러 발생!
# Error: Replication factor: 3 larger than available brokers: 1
```

**학습 포인트**:
- ✅ 단일 노드에서는 복제 불가
- ✅ 고가용성 없음 (컨테이너 중지 시 전체 중단)

---

## 2단계: 로컬 3-노드 클러스터

### 목표 구조

```
┌─────────────────────────────────────────────────────────┐
│  내 맥북                                                 │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐       │
│  │  kafka1     │ │  kafka2     │ │  kafka3     │       │
│  │  :9092      │ │  :9093      │ │  :9094      │       │
│  └─────────────┘ └─────────────┘ └─────────────┘       │
└─────────────────────────────────────────────────────────┘
```

### 2.1 docker-compose.yml 백업

```bash
# 현재 설정 백업
cp docker-compose.yml docker-compose.single-node.yml
```

### 2.2 3-노드 docker-compose.yml 작성

`docker-compose.yml` 파일을 다음과 같이 수정:

```yaml
services:
  kafka1:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka1
    hostname: kafka1
    ports:
      - "9092:9092"
      - "19093:9093"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka1:9093,2@kafka2:9093,3@kafka3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://kafka1:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://kafka1:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka1:29092,PLAINTEXT_HOST://localhost:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka1-data:/tmp/kraft-combined-logs
    networks:
      - kafka-network

  kafka2:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka2
    hostname: kafka2
    ports:
      - "9093:9092"
      - "29093:9093"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka1:9093,2@kafka2:9093,3@kafka3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://kafka2:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://kafka2:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka2:29092,PLAINTEXT_HOST://localhost:9093'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka2-data:/tmp/kraft-combined-logs
    networks:
      - kafka-network

  kafka3:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka3
    hostname: kafka3
    ports:
      - "9094:9092"
      - "39093:9093"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka1:9093,2@kafka2:9093,3@kafka3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://kafka3:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://kafka3:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka3:29092,PLAINTEXT_HOST://localhost:9094'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka3-data:/tmp/kraft-combined-logs
    networks:
      - kafka-network

volumes:
  kafka1-data:
    driver: local
  kafka2-data:
    driver: local
  kafka3-data:
    driver: local

networks:
  kafka-network:
    driver: bridge
```

### 2.3 클러스터 시작

```bash
# 1. 기존 컨테이너 정리
docker compose down -v

# 2. 3-노드 클러스터 시작
docker compose up -d

# 3. 모든 컨테이너 확인
docker ps

# 4. 각 노드 로그 확인
docker compose logs kafka1 | grep "Kafka Server started"
docker compose logs kafka2 | grep "Kafka Server started"
docker compose logs kafka3 | grep "Kafka Server started"
```

### 2.4 클러스터 상태 확인

```bash
# 클러스터 메타데이터 확인
docker exec kafka1 kafka-metadata \
  --snapshot /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --print

# 브로커 목록 확인
docker exec kafka1 kafka-broker-api-versions \
  --bootstrap-server localhost:9092
```

### 2.5 복제 테스트

```bash
# 복제 계수 3으로 토픽 생성
docker exec kafka1 kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic replicated-topic \
  --partitions 3 \
  --replication-factor 3

# 토픽 상세 정보 확인
docker exec kafka1 kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic replicated-topic

# 출력 예시:
# Topic: replicated-topic  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
# Topic: replicated-topic  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
# Topic: replicated-topic  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
```

**학습 포인트**:
- ✅ 각 파티션이 3개의 복제본을 가짐
- ✅ 리더가 각 브로커에 분산됨
- ✅ ISR (In-Sync Replicas)가 모두 동기화됨

### 2.6 고가용성 테스트

```bash
# 1. 메시지 전송 시작 (백그라운드)
docker exec -it kafka1 kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic replicated-topic

# 메시지 입력:
# message 1
# message 2
# message 3

# 2. (다른 터미널) kafka1 중지
docker stop kafka1

# 3. kafka2로 메시지 계속 전송 가능한지 확인
docker exec -it kafka2 kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic replicated-topic

# message 4 (여전히 작동!)
# message 5

# 4. 메시지 수신 확인
docker exec kafka3 kafka-console-consumer \
  --bootstrap-server localhost:9094 \
  --topic replicated-topic \
  --from-beginning

# 5. kafka1 재시작
docker start kafka1

# 6. 리더 재분배 확인
docker exec kafka2 kafka-topics \
  --bootstrap-server localhost:9093 \
  --describe \
  --topic replicated-topic
```

**학습 포인트**:
- ✅ 1개 노드가 죽어도 클러스터 작동
- ✅ 리더 자동 재선출
- ✅ 데이터 손실 없음

### 2.7 리소스 사용량 확인

```bash
# 컨테이너별 리소스 사용량
docker stats --no-stream

# 총 메모리 사용량 계산
docker stats --no-stream --format "table {{.Container}}\t{{.MemUsage}}"
```

### 2.8 Spring Boot 연결 테스트

`application.yml` 수정:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092,localhost:9093,localhost:9094
    consumer:
      group-id: my-group
    producer:
      acks: all  # 모든 복제본에 쓰기 완료 대기
```

---

## 3단계: GCP 3-인스턴스 클러스터

### 목표 구조

```
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  GCP VM 1        │  │  GCP VM 2        │  │  GCP VM 3        │
│  10.0.1.10       │  │  10.0.1.11       │  │  10.0.1.12       │
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │  kafka1    │◄─┼──┼─►│  kafka2    │◄─┼──┼─►│  kafka3    │  │
│  │  :9092     │  │  │  │  :9092     │  │  │  │  :9092     │  │
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└──────────────────┘  └──────────────────┘  └──────────────────┘
```

### 3.1 GCP 인스턴스 생성

#### 방법 1: gcloud CLI 사용

```bash
# 1. 프로젝트 설정
gcloud config set project YOUR_PROJECT_ID

# 2. 3개 인스턴스 생성
for i in 1 2 3; do
  gcloud compute instances create kafka-node-$i \
    --zone=asia-northeast3-a \
    --machine-type=e2-medium \
    --image-family=ubuntu-2204-lts \
    --image-project=ubuntu-os-cloud \
    --boot-disk-size=20GB \
    --tags=kafka-cluster
done

# 3. 인스턴스 IP 확인
gcloud compute instances list --filter="name~kafka-node"
```

#### 방법 2: GCP Console 사용

1. GCP Console → Compute Engine → VM 인스턴스
2. "인스턴스 만들기" 클릭
3. 설정:
   - 이름: `kafka-node-1`, `kafka-node-2`, `kafka-node-3`
   - 리전: `asia-northeast3 (서울)`
   - 머신 유형: `e2-medium` (2 vCPU, 4GB 메모리)
   - 부팅 디스크: Ubuntu 22.04 LTS, 20GB
   - 네트워크 태그: `kafka-cluster`

### 3.2 방화벽 규칙 생성

```bash
# Kafka 포트 오픈
gcloud compute firewall-rules create kafka-cluster-allow \
  --allow tcp:9092,tcp:9093,tcp:29092 \
  --source-ranges=0.0.0.0/0 \
  --target-tags=kafka-cluster \
  --description="Allow Kafka ports"

# SSH 포트 확인 (기본적으로 열려있음)
gcloud compute firewall-rules list --filter="name~default-allow-ssh"
```

### 3.3 각 인스턴스에 Docker 설치

```bash
# 각 인스턴스에 SSH 접속
gcloud compute ssh kafka-node-1 --zone=asia-northeast3-a

# Docker 설치 스크립트
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg

echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

# Docker 권한 설정
sudo usermod -aG docker $USER
newgrp docker

# Docker 확인
docker --version
docker compose version
```

**위 과정을 kafka-node-2, kafka-node-3에서도 반복**

### 3.4 내부 IP 주소 확인

```bash
# 각 인스턴스의 내부 IP 확인
gcloud compute instances list --filter="name~kafka-node" \
  --format="table(name,networkInterfaces[0].networkIP)"

# 출력 예시:
# NAME          INTERNAL_IP
# kafka-node-1  10.178.0.2
# kafka-node-2  10.178.0.3
# kafka-node-3  10.178.0.4
```

**이 IP 주소를 메모해두세요!**

### 3.5 각 인스턴스에 docker-compose.yml 배포

#### kafka-node-1 (10.178.0.2)

```bash
# SSH 접속
gcloud compute ssh kafka-node-1 --zone=asia-northeast3-a

# 작업 디렉토리 생성
mkdir -p ~/kafka
cd ~/kafka

# docker-compose.yml 생성
cat > docker-compose.yml << 'EOF'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    hostname: kafka1
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      # 실제 내부 IP로 변경!
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@10.178.0.2:9093,2@10.178.0.3:9093,3@10.178.0.4:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      # 실제 내부 IP로 변경!
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://10.178.0.2:29092,PLAINTEXT_HOST://10.178.0.2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka-data:/tmp/kraft-combined-logs
    restart: unless-stopped

volumes:
  kafka-data:
    driver: local
EOF
```

#### kafka-node-2 (10.178.0.3)

```bash
# SSH 접속
gcloud compute ssh kafka-node-2 --zone=asia-northeast3-a

# 작업 디렉토리 생성
mkdir -p ~/kafka
cd ~/kafka

# docker-compose.yml 생성
cat > docker-compose.yml << 'EOF'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    hostname: kafka2
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@10.178.0.2:9093,2@10.178.0.3:9093,3@10.178.0.4:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://10.178.0.3:29092,PLAINTEXT_HOST://10.178.0.3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka-data:/tmp/kraft-combined-logs
    restart: unless-stopped

volumes:
  kafka-data:
    driver: local
EOF
```

#### kafka-node-3 (10.178.0.4)

```bash
# SSH 접속
gcloud compute ssh kafka-node-3 --zone=asia-northeast3-a

# 작업 디렉토리 생성
mkdir -p ~/kafka
cd ~/kafka

# docker-compose.yml 생성
cat > docker-compose.yml << 'EOF'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    hostname: kafka3
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@10.178.0.2:9093,2@10.178.0.3:9093,3@10.178.0.4:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://10.178.0.4:29092,PLAINTEXT_HOST://10.178.0.4:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
    volumes:
      - kafka-data:/tmp/kraft-combined-logs
    restart: unless-stopped

volumes:
  kafka-data:
    driver: local
EOF
```

### 3.6 클러스터 시작

```bash
# 각 노드에서 실행 (순서대로)

# kafka-node-1
cd ~/kafka
docker compose up -d
docker compose logs -f

# kafka-node-2
cd ~/kafka
docker compose up -d
docker compose logs -f

# kafka-node-3
cd ~/kafka
docker compose up -d
docker compose logs -f
```

### 3.7 클러스터 상태 확인

```bash
# kafka-node-1에서 실행
docker exec kafka kafka-broker-api-versions \
  --bootstrap-server 10.178.0.2:9092

# 클러스터 메타데이터 확인
docker exec kafka kafka-metadata \
  --snapshot /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --print
```

### 3.8 외부 IP로 접근 설정 (선택사항)

외부에서 접근하려면 외부 IP를 사용해야 합니다.

```bash
# 외부 IP 확인
gcloud compute instances list --filter="name~kafka-node" \
  --format="table(name,networkInterfaces[0].accessConfigs[0].natIP)"

# 출력 예시:
# NAME          EXTERNAL_IP
# kafka-node-1  34.64.123.45
# kafka-node-2  34.64.123.46
# kafka-node-3  34.64.123.47
```

`docker-compose.yml`의 `KAFKA_ADVERTISED_LISTENERS` 수정:

```yaml
# 내부 IP + 외부 IP 모두 광고
KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://10.178.0.2:29092,PLAINTEXT_HOST://34.64.123.45:9092'
```

### 3.9 로컬에서 GCP 클러스터 접속

```bash
# 로컬 맥북에서 실행
kafka-topics --bootstrap-server 34.64.123.45:9092,34.64.123.46:9092,34.64.123.47:9092 \
  --list
```

Spring Boot 설정:

```yaml
spring:
  kafka:
    bootstrap-servers: 34.64.123.45:9092,34.64.123.46:9092,34.64.123.47:9092
```

### 3.10 고가용성 테스트

```bash
# 1. 토픽 생성
docker exec kafka kafka-topics \
  --bootstrap-server 10.178.0.2:9092 \
  --create \
  --topic production-topic \
  --partitions 6 \
  --replication-factor 3

# 2. kafka-node-1 인스턴스 중지
gcloud compute instances stop kafka-node-1 --zone=asia-northeast3-a

# 3. kafka-node-2에서 여전히 작동하는지 확인
gcloud compute ssh kafka-node-2 --zone=asia-northeast3-a
docker exec kafka kafka-topics \
  --bootstrap-server 10.178.0.3:9092 \
  --list

# 4. kafka-node-1 재시작
gcloud compute instances start kafka-node-1 --zone=asia-northeast3-a
```

### 3.11 모니터링 설정 (선택사항)

각 노드에 Prometheus Exporter 추가:

```yaml
# docker-compose.yml에 추가
services:
  kafka:
    # ... 기존 설정
    
  kafka-exporter:
    image: danielqsj/kafka-exporter
    container_name: kafka-exporter
    ports:
      - "9308:9308"
    command:
      - '--kafka.server=kafka:9092'
    depends_on:
      - kafka
    restart: unless-stopped
```

### 3.12 리소스 정리

```bash
# 인스턴스 중지 (과금 절약)
gcloud compute instances stop kafka-node-1 kafka-node-2 kafka-node-3 \
  --zone=asia-northeast3-a

# 인스턴스 삭제 (완전 제거)
gcloud compute instances delete kafka-node-1 kafka-node-2 kafka-node-3 \
  --zone=asia-northeast3-a

# 방화벽 규칙 삭제
gcloud compute firewall-rules delete kafka-cluster-allow
```

---

## 📊 단계별 비교표

| 항목 | 1단계: 단일 노드 | 2단계: 로컬 3-노드 | 3단계: GCP 3-인스턴스 |
|------|-----------------|-------------------|---------------------|
| **서버 수** | 1대 (로컬) | 1대 (로컬) | 3대 (GCP) |
| **컨테이너 수** | 1개 | 3개 | 3개 (각 서버 1개) |
| **복제 가능** | ❌ | ✅ | ✅ |
| **고가용성** | ❌ | ⚠️ (제한적) | ✅ |
| **접속 주소** | `localhost:9092` | `localhost:9092,9093,9094` | `외부IP:9092` × 3 |
| **비용** | 무료 | 무료 | 유료 (시간당 과금) |
| **용도** | 개발/학습 | 클러스터 테스트 | 운영 환경 시뮬레이션 |

---

## 🎯 학습 체크리스트

### 1단계 완료 후
- [ ] Kafka 기본 명령어 숙지
- [ ] 토픽, 파티션 개념 이해
- [ ] Producer/Consumer 동작 확인
- [ ] 단일 노드의 제약사항 이해

### 2단계 완료 후
- [ ] 복제 계수 개념 이해
- [ ] 리더/팔로워 역할 이해
- [ ] ISR (In-Sync Replicas) 이해
- [ ] 장애 복구 메커니즘 확인
- [ ] 리소스 사용량 모니터링

### 3단계 완료 후
- [ ] 실제 운영 환경 구성 경험
- [ ] 네트워크 설정 이해
- [ ] 방화벽 규칙 설정
- [ ] 외부 접근 설정
- [ ] 진정한 고가용성 확인

---

## 🔧 트러블슈팅

### 문제 1: 컨테이너가 시작되지 않음

```bash
# 로그 확인
docker compose logs kafka

# 포트 충돌 확인
lsof -i :9092

# 볼륨 초기화
docker compose down -v
docker compose up -d
```

### 문제 2: 클러스터 노드 간 통신 실패

```bash
# 네트워크 연결 확인
docker exec kafka1 ping kafka2

# 방화벽 확인 (GCP)
gcloud compute firewall-rules list

# 포트 리스닝 확인
docker exec kafka netstat -tuln | grep 9093
```

### 문제 3: 복제가 동작하지 않음

```bash
# ISR 확인
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic your-topic

# min.insync.replicas 확인
docker exec kafka kafka-configs \
  --bootstrap-server localhost:9092 \
  --describe \
  --entity-type topics \
  --entity-name your-topic
```

---

## 📚 추가 학습 자료

- [Kafka 공식 문서](https://kafka.apache.org/documentation/)
- [Confluent Kafka 가이드](https://docs.confluent.io/)
- [KRaft 모드 설명](https://kafka.apache.org/documentation/#kraft)

---

## 다음 단계

이 가이드를 완료한 후:
1. Spring Boot와 Kafka 통합
2. Kafka Streams 학습
3. Schema Registry 도입
4. 모니터링 시스템 구축 (Prometheus + Grafana)
5. 보안 설정 (SSL/SASL)
