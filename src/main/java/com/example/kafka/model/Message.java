package com.example.kafka.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * Kafka를 통해 전송될 메시지 모델 클래스
 * 
 * 이 클래스는 Producer가 전송하고 Consumer가 수신하는 데이터의 구조를 정의합니다.
 * 
 * Lombok 어노테이션 설명:
 * - @Data: getter, setter, toString, equals, hashCode 메서드를 자동 생성
 * - @NoArgsConstructor: 파라미터가 없는 기본 생성자 생성 (JSON 역직렬화에 필요)
 * - @AllArgsConstructor: 모든 필드를 파라미터로 받는 생성자 생성
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Message {

    /**
     * 메시지 고유 ID
     */
    private String id;

    /**
     * 메시지 내용
     */
    private String content;

    /**
     * 메시지 생성 시간
     */
    private LocalDateTime timestamp;
}
