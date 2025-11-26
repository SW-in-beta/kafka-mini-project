package com.example.kafka.producer;

import com.example.kafka.model.Message;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Producer REST API 컨트롤러
 * 
 * 이 클래스는 HTTP 요청을 받아 Kafka로 메시지를 전송하는 역할을 합니다.
 * 
 * 어노테이션 설명:
 * - @RestController: REST API 컨트롤러임을 나타냄 (@Controller + @ResponseBody)
 * - @RequestMapping: 이 컨트롤러의 기본 URL 경로 설정
 * - @RequiredArgsConstructor: final 필드에 대한 생성자 자동 생성
 */
@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class ProducerController {

    private final KafkaProducer kafkaProducer;

    /**
     * 메시지 전송 API
     * 
     * HTTP POST 요청으로 메시지를 받아 Kafka로 전송합니다.
     * 
     * @param request 클라이언트가 보낸 메시지 요청 (content만 포함)
     * @return ResponseEntity 응답 (생성된 메시지 정보 반환)
     * 
     *         동작 과정:
     *         1. 클라이언트가 POST /api/messages로 JSON 요청 전송
     *         예: {"content": "Hello Kafka!"}
     * 
     *         2. Message 객체 생성
     *         - id: UUID로 자동 생성
     *         - content: 클라이언트가 보낸 내용
     *         - timestamp: 현재 시간
     * 
     *         3. KafkaProducer를 통해 메시지 전송
     * 
     *         4. 생성된 메시지를 클라이언트에게 반환
     */
    @PostMapping
    public ResponseEntity<Message> sendMessage(@RequestBody MessageRequest request) {
        // 메시지 객체 생성
        Message message = new Message(
                UUID.randomUUID().toString(), // 고유 ID 생성
                request.getContent(), // 요청에서 받은 내용
                LocalDateTime.now() // 현재 시간
        );

        // Kafka로 메시지 전송
        kafkaProducer.sendMessage(message);

        // 클라이언트에게 생성된 메시지 반환
        return ResponseEntity.ok(message);
    }

    /**
     * 메시지 요청 DTO (Data Transfer Object)
     * 
     * 클라이언트가 보내는 요청의 구조를 정의합니다.
     * 내부 클래스로 정의하여 이 컨트롤러에서만 사용됨을 명시합니다.
     */
    public static class MessageRequest {
        private String content;

        public MessageRequest() {
        }

        public String getContent() {
            return content;
        }

        public void setContent(String content) {
            this.content = content;
        }
    }
}
