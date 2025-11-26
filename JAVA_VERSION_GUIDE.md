# Java 버전 호환성 안내

## 현재 상황
시스템에 Java 25가 설치되어 있습니다. 하지만 현재 Gradle 8.10은 Java 23까지만 공식 지원합니다.

## 해결 방법

### 방법 1: Java 17 또는 21 설치 (권장)

Spring Boot 3.2.0은 Java 17 이상을 요구하며, Java 17 또는 21 사용을 권장합니다.

#### macOS에서 Java 설치:

**SDKMAN 사용 (권장):**
```bash
# SDKMAN 설치
curl -s "https://get.sdkman.io" | bash
source "$HOME/.sdkman/bin/sdkman-init.sh"

# Java 21 설치
sdk install java 21.0.1-tem

# 프로젝트에서 Java 21 사용
sdk use java 21.0.1-tem
```

**Homebrew 사용:**
```bash
# Java 21 설치
brew install openjdk@21

# 환경 변수 설정
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
export PATH=$JAVA_HOME/bin:$PATH
```

### 방법 2: Gradle에서 Java 버전 지정

프로젝트 루트에 `gradle.properties` 파일을 생성하고 다음 내용 추가:

```properties
org.gradle.java.home=/path/to/java17or21
```

### 방법 3: 현재 Java 25로 계속 진행 (실험적)

Java 25는 실험적 버전이므로 일부 기능이 제대로 작동하지 않을 수 있습니다.

## 빌드 후 다음 단계

Java 버전 문제를 해결한 후:

```bash
# 프로젝트 빌드
./gradlew clean build -x test

# 애플리케이션 실행 (Docker 설치 필요)
docker-compose up -d
./gradlew bootRun
```

## Docker 설치 안내

Kafka 테스트를 위해서는 Docker가 필요합니다:

1. [Docker Desktop for Mac](https://www.docker.com/products/docker-desktop) 다운로드
2. 설치 후 Docker Desktop 실행
3. 터미널에서 확인: `docker --version`

Docker 설치 후 다음 명령어로 Kafka 환경 시작:
```bash
cd /Users/sangwonlee/.gemini/antigravity/scratch/kafka-mini-project
docker-compose up -d
```
