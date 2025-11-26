package com.example.kafka.consumer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Kafka Consumer 서비스
 * 
 * 이 클래스는 Kafka Topic에서 메시지를 수신하여 처리하는 역할을 합니다.
 * 
 * 어노테이션 설명:
 * - @Service: 비즈니스 로직을 처리하는 서비스 계층
 * - @Slf4j: 로깅을 위한 log 객체 자동 생성
 */
@Service
@Slf4j
public class KafkaConsumer {

    /**
     * Kafka 메시지를 수신하는 리스너 메서드
     * 
     * @KafkaListener 어노테이션 설명:
     *                - topics: 구독할 Topic 이름 (KafkaConfig.TOPIC_NAME = "demo-topic")
     *                - groupId: Consumer 그룹 ID
     *                * 같은 그룹의 Consumer들은 메시지를 분산해서 처리합니다.
     *                * 예: Consumer가 3개면 메시지를 나눠서 처리 (부하 분산)
     * 
     * @param message 수신한 메시지 객체
     * 
     *                동작 과정:
     *                1. Kafka Topic에 새 메시지가 도착하면 자동으로 이 메서드 호출
     *                2. Spring Kafka가 JSON을 Message 객체로 자동 역직렬화
     *                3. 메시지 내용을 로그로 출력
     * 
     *                실무에서는 여기서:
     *                - 데이터베이스에 저장
     *                - 외부 API 호출
     *                - 비즈니스 로직 처리
     *                등의 작업을 수행합니다.
     */
    @KafkaListener(topics = KafkaConfig.TOPIC_NAME, groupId = "kafka-consumer-group")
    public void consume(Message message) {
        log.info("========================================");
        log.info("📨 Consumed message from Kafka:");
        log.info("   ID: {}", message.getId());
        log.info("   Content: {}", message.getContent());
        log.info("   Timestamp: {}", message.getTimestamp());
        log.info("========================================");

        // 여기에 실제 비즈니스 로직을 추가할 수 있습니다.
        // 예: 데이터베이스 저장, 알림 전송, 데이터 변환 등
    }
}
