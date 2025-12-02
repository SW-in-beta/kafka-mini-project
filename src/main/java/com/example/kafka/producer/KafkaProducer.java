package com.example.kafka.producer;

import com.example.kafka.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka Producer 서비스
 * 
 * 이 클래스는 메시지를 Kafka Topic으로 전송하는 역할을 합니다.
 * 
 * 어노테이션 설명:
 * - @Service: 이 클래스가 비즈니스 로직을 처리하는 서비스 계층임을 나타냄
 * - @RequiredArgsConstructor: final 필드에 대한 생성자를 자동 생성 (의존성 주입용)
 * - @Slf4j: 로깅을 위한 log 객체를 자동 생성
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducer {

    /**
     * KafkaTemplate: Spring Kafka에서 제공하는 메시지 전송 템플릿
     * 
     * - 제네릭 타입 <String, Message>:
     * * String: 메시지의 Key 타입 (파티션 결정에 사용)
     * * Message: 메시지의 Value 타입 (실제 전송할 데이터)
     * 
     * - Spring Boot가 application.yml 설정을 읽어 자동으로 생성해줍니다.
     */
    private final KafkaTemplate<String, Message> kafkaTemplate;

    /**
     * 기본 Kafka Topic 이름
     * 
     * @Value 어노테이션 설명:
     *        - application.yml의 설정 값을 필드에 주입합니다.
     *        - "${kafka.topic.default:demo-topic}" 형식:
     *        * kafka.topic.default: application.yml에서 찾을 속성 경로
     *        * :demo-topic: 속성이 없을 때 사용할 기본값 (fallback)
     * 
     *        장점:
     *        - 코드 변경 없이 설정 파일만으로 Topic 변경 가능
     *        - 환경별(dev, prod)로 다른 Topic 사용 가능
     *        - 하드코딩 방지
     */
    @Value("${kafka.topic.default:demo-topic}")
    private String defaultTopic;

    /**
     * 기본 Topic으로 메시지 전송 (Key 없음)
     * 
     * @param message 전송할 메시지 객체
     * 
     *                사용 예시:
     *                kafkaProducer.sendMessage(message);
     *                → "demo-topic"으로 전송, Key는 null (파티션 랜덤 할당)
     */
    public void sendMessage(Message message) {
        sendMessage(defaultTopic, null, message);
    }

    /**
     * 지정한 Topic으로 메시지 전송 (Key 없음)
     * 
     * @param topic   전송할 Topic 이름
     * @param message 전송할 메시지 객체
     * 
     *                사용 예시:
     *                kafkaProducer.sendMessage("order-topic", message);
     *                → "order-topic"으로 전송, Key는 null (파티션 랜덤 할당)
     */
    public void sendMessage(String topic, Message message) {
        sendMessage(topic, null, message);
    }

    /**
     * 지정한 Topic과 Key로 메시지 전송 (순서 보장)
     * 
     * @param topic   전송할 Topic 이름
     * @param key     메시지 Key (같은 Key는 같은 파티션으로 전송되어 순서 보장)
     * @param message 전송할 메시지 객체
     * 
     *                동작 과정:
     *                1. kafkaTemplate.send()로 메시지 전송 (비동기)
     *                2. CompletableFuture를 반환받아 결과를 처리
     *                3. whenComplete()로 성공/실패 콜백 등록
     *                - 성공 시: Topic, 파티션, 오프셋 정보 로깅
     *                - 실패 시: 에러 메시지 로깅
     * 
     *                Key의 역할:
     *                - null: 파티션이 라운드로빈 방식으로 랜덤 할당
     *                - "user-123": hash(key) % partition_count로 파티션 결정
     *                → 같은 Key는 항상 같은 파티션 → 순서 보장!
     * 
     *                사용 예시:
     *                kafkaProducer.sendMessage("order-topic", "user-123", message);
     *                → "order-topic"으로 전송, "user-123"의 모든 메시지는 같은 파티션으로
     */
    public void sendMessage(String topic, String key, Message message) {
        log.info("Sending message to topic: [{}] with key: [{}], message: {}", topic, key, message);

        // 메시지 전송 (비동기)
        CompletableFuture<SendResult<String, Message>> future = kafkaTemplate.send(topic, key, message);

        // 전송 결과 처리
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                // 성공
                log.info("✅ Message sent successfully to topic: [{}], partition: [{}], offset: [{}]",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                // 실패
                log.error("❌ Failed to send message to topic: [{}] due to: {}", topic, ex.getMessage());
            }
        });
    }
}
