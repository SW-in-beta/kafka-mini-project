package com.example.kafka.producer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
     * 메시지를 Kafka Topic으로 전송하는 메서드
     * 
     * @param message 전송할 메시지 객체
     * 
     *                동작 과정:
     *                1. kafkaTemplate.send()로 메시지 전송 (비동기)
     *                2. CompletableFuture를 반환받아 결과를 처리
     *                3. whenComplete()로 성공/실패 콜백 등록
     *                - 성공 시: 메시지가 저장된 파티션과 오프셋 정보 로깅
     *                - 실패 시: 에러 메시지 로깅
     */
    public void sendMessage(Message message) {
        log.info("Sending message: {}", message);

        // 메시지 전송 (비동기)
        CompletableFuture<SendResult<String, Message>> future = kafkaTemplate.send(KafkaConfig.TOPIC_NAME, message);

        // 전송 결과 처리
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                // 성공
                log.info("Message sent successfully: [{}] with offset: [{}]",
                        message,
                        result.getRecordMetadata().offset());
            } else {
                // 실패
                log.error("Unable to send message: [{}] due to: {}",
                        message,
                        ex.getMessage());
            }
        });
    }
}
