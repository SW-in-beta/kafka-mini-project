package com.example.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka 설정 클래스
 * 
 * 이 클래스는 Kafka Topic을 자동으로 생성하는 역할을 합니다.
 * 
 * @Configuration: 이 클래스가 Spring의 설정 클래스임을 나타냅니다.
 *                 Spring 컨테이너는 이 클래스의 @Bean 메서드들을 실행하여 빈을 생성합니다.
 */
@Configuration
public class KafkaConfig {

    /**
     * Kafka Topic 이름을 상수로 정의
     * 
     * Topic이란?
     * - Kafka에서 메시지를 분류하는 카테고리입니다.
     * - Producer는 특정 Topic으로 메시지를 전송하고,
     * - Consumer는 특정 Topic을 구독하여 메시지를 수신합니다.
     */

    /**
     * Kafka Topic을 생성하는 Bean
     * 
     * @return NewTopic 객체
     * 
     *         TopicBuilder 설명:
     *         - name(): Topic 이름 설정
     *         - partitions(): 파티션 개수 (병렬 처리를 위한 분할 단위, 1개면 순차 처리)
     *         - replicas(): 복제본 개수 (데이터 안정성을 위한 복사본, 1개면 복제 없음)
     *         - build(): Topic 생성
     * 
     *         이 Bean이 있으면 애플리케이션 시작 시 자동으로 Topic이 생성됩니다.
     *         (이미 존재하면 무시됨)
     */
    @Bean
    public NewTopic demoTopic() {
        return createTopic("demo-topic", 1, 1);
    }

    @Bean
    private NewTopic createTopic(String name, int partitions, int replicas) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
}
