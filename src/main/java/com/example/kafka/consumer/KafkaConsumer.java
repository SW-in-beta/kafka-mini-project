package com.example.kafka.consumer;

import com.example.kafka.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Kafka Consumer 서비스
 * 
 * 이 클래스는 Kafka Topic에서 메시지를 수신하여 처리하는 역할을 합니다.
 * 
 * 실무 패턴:
 * - 토픽별로 리스너를 분리하여 각각 다른 비즈니스 로직 처리
 * - application.yml에서 토픽 설정을 읽어 동적으로 구독
 * - 메시지 헤더 정보를 활용하여 상세한 로깅 및 처리
 * 
 * 어노테이션 설명:
 * - @Service: 비즈니스 로직을 처리하는 서비스 계층
 * - @Slf4j: 로깅을 위한 log 객체 자동 생성
 */
@Service
@Slf4j
public class KafkaConsumer {

    /**
     * 기본 Topic 메시지 수신 리스너
     * 
     * @KafkaListener 어노테이션 설명:
     *                - topics: application.yml의 ${kafka.topic.default} 값을 읽어서 구독
     *                → 설정 파일만 변경하면 다른 토픽 구독 가능!
     *                - groupId: Consumer 그룹 ID
     *                → 같은 그룹의 Consumer들은 메시지를 분산해서 처리
     *                - containerFactory: 특정 설정을 사용하고 싶을 때 지정 (선택사항)
     * 
     * @Payload: 메시지 본문 (Message 객체)
     * @Header: 메시지 헤더 정보
     *          - RECEIVED_TOPIC: 메시지가 온 토픽 이름
     *          - RECEIVED_PARTITION: 파티션 번호
     *          - OFFSET: 오프셋 (메시지 위치)
     *          - RECEIVED_TIMESTAMP: 메시지 수신 시간
     * 
     *          동작 과정:
     *          1. Kafka Topic에 새 메시지가 도착하면 자동으로 이 메서드 호출
     *          2. Spring Kafka가 JSON을 Message 객체로 자동 역직렬화
     *          3. 헤더 정보를 추출하여 상세한 로깅
     *          4. 비즈니스 로직 처리
     */
    @KafkaListener(topics = "${kafka.topic.default}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeDefaultTopic(
            @Payload Message message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("========================================");
        log.info("📨 Consumed message from Kafka:");
        log.info("   Topic: {}", topic);
        log.info("   Partition: {}", partition);
        log.info("   Offset: {}", offset);
        log.info("   Message ID: {}", message.getId());
        log.info("   Content: {}", message.getContent());
        log.info("   Timestamp: {}", message.getTimestamp());
        log.info("========================================");

        // 기본 토픽 처리 로직
        processDefaultMessage(message);
    }

    /**
     * 주문 Topic 메시지 수신 리스너 (예시)
     * 
     * 실무에서는 도메인별로 리스너를 분리합니다.
     * 예: 주문, 결제, 알림, 로그 등
     * 
     * 사용 예시:
     * - Producer에서: kafkaProducer.sendMessage("order-topic", orderId, message)
     * - Consumer에서: 이 메서드가 자동으로 호출됨
     */
    @KafkaListener(topics = "order-topic", groupId = "${spring.kafka.consumer.group-id}", autoStartup = "false" // 필요할
                                                                                                                // 때만
                                                                                                                // 활성화
                                                                                                                // (기본:
                                                                                                                // 비활성)
    )
    public void consumeOrderTopic(
            @Payload Message message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("🛒 Order message received from topic: {}, key: {}", topic, key);
        log.info("   Order ID (from key): {}", key);
        log.info("   Message: {}", message);

        // 주문 처리 로직
        processOrderMessage(key, message);
    }

    /**
     * 알림 Topic 메시지 수신 리스너 (예시)
     */
    @KafkaListener(topics = "notification-topic", groupId = "${spring.kafka.consumer.group-id}", autoStartup = "false" // 필요할
                                                                                                                       // 때만
                                                                                                                       // 활성화
    )
    public void consumeNotificationTopic(
            @Payload Message message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.info("🔔 Notification message received from topic: {}", topic);
        log.info("   Message: {}", message);

        // 알림 처리 로직
        processNotificationMessage(message);
    }

    /**
     * 패턴 매칭으로 여러 토픽 동시 구독 (예시)
     * 
     * topicPattern을 사용하면 정규식으로 여러 토픽을 한 번에 구독 가능
     * 예: "log-.*" → log-user, log-order, log-payment 모두 구독
     */
    @KafkaListener(topicPattern = "log-.*", groupId = "${spring.kafka.consumer.group-id}", autoStartup = "false" // 필요할
                                                                                                                 // 때만
                                                                                                                 // 활성화
    )
    public void consumeLogTopics(
            @Payload Message message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.info("📝 Log message received from topic: {}", topic);
        log.info("   Message: {}", message);

        // 로그 처리 로직 (토픽별로 다르게 처리 가능)
        processLogMessage(topic, message);
    }

    // ========== 비즈니스 로직 처리 메서드들 ==========

    /**
     * 기본 메시지 처리 로직
     */
    private void processDefaultMessage(Message message) {
        // 실무 예시:
        // - 데이터베이스에 저장
        // - 캐시 업데이트
        // - 통계 집계
        log.debug("Processing default message: {}", message.getId());
    }

    /**
     * 주문 메시지 처리 로직
     */
    private void processOrderMessage(String orderId, Message message) {
        // 실무 예시:
        // - 주문 상태 업데이트
        // - 재고 차감
        // - 결제 시스템 연동
        // - 배송 시스템 알림
        log.debug("Processing order message for order: {}", orderId);

        // 예시: 멱등성 보장을 위한 중복 체크
        // if (orderRepository.existsById(orderId)) {
        // log.warn("Duplicate order message: {}", orderId);
        // return;
        // }
        // orderRepository.save(order);
    }

    /**
     * 알림 메시지 처리 로직
     */
    private void processNotificationMessage(Message message) {
        // 실무 예시:
        // - 이메일 전송
        // - SMS 전송
        // - 푸시 알림
        // - 웹훅 호출
        log.debug("Processing notification message: {}", message.getId());
    }

    /**
     * 로그 메시지 처리 로직
     */
    private void processLogMessage(String topic, Message message) {
        // 실무 예시:
        // - 로그 집계
        // - Elasticsearch에 저장
        // - 모니터링 시스템 연동
        log.debug("Processing log message from topic: {}", topic);

        // 토픽별로 다른 처리
        if (topic.equals("log-user")) {
            // 사용자 로그 처리
        } else if (topic.equals("log-order")) {
            // 주문 로그 처리
        }
    }
}
