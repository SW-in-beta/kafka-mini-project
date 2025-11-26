package com.example.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot 애플리케이션의 진입점(Entry Point)
 * 
 * @SpringBootApplication 어노테이션은 다음 3가지를 포함합니다:
 *                        1. @Configuration: 이 클래스가 설정 클래스임을 나타냄
 *                        2. @EnableAutoConfiguration: Spring Boot의 자동 설정 활성화
 *                        3. @ComponentScan: 현재 패키지와 하위 패키지의 컴포넌트를 스캔
 */
@SpringBootApplication
public class KafkaApplication {

    public static void main(String[] args) {
        // Spring Boot 애플리케이션 실행
        SpringApplication.run(KafkaApplication.class, args);
    }
}
