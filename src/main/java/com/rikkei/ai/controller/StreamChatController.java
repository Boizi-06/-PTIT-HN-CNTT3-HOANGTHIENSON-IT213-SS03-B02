package com.rikkei.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

/**
 * Controller xử lý Stream dữ liệu câu trả lời từ AI theo chuẩn SSE (Server-Sent Events).
 */
@RestController
public class StreamChatController {

    private final ChatModel chatModel;

    public StreamChatController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint Stream chữ về client theo chuẩn SSE.
     * Sử dụng produces = MediaType.TEXT_EVENT_STREAM_VALUE để ngăn chặn Server Buffering.
     */
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamResponse(@RequestParam String message) {
        if (message == null || message.trim().isEmpty()) {
            return Flux.just("Lỗi: Thông điệp không được để trống!");
        }

        return this.chatModel.stream(new Prompt(message))
                // 1. Trích xuất an toàn nội dung text từ từng chunk ChatResponse
                .map(chatResponse -> {
                    if (chatResponse != null 
                            && chatResponse.getResult() != null 
                            && chatResponse.getResult().getOutput() != null 
                            && chatResponse.getResult().getOutput().getContent() != null) {
                        return chatResponse.getResult().getOutput().getContent();
                    }
                    return "";
                })
                // 2. Lọc bỏ các chunk văn bản rỗng để tránh tạo các frame SSE thừa
                .filter(text -> !text.isEmpty());
    }

    /**
     * Phương án nâng cao: Trả về dạng ServerSentEvent<String> đầy đủ thông tin Event / Data
     */
    @GetMapping(value = "/api/v1/ai/stream-sse", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> getAdvancedStreamSse(@RequestParam String message) {
        return this.chatModel.stream(new Prompt(message))
                .map(chatResponse -> {
                    if (chatResponse != null 
                            && chatResponse.getResult() != null 
                            && chatResponse.getResult().getOutput() != null 
                            && chatResponse.getResult().getOutput().getContent() != null) {
                        return chatResponse.getResult().getOutput().getContent();
                    }
                    return "";
                })
                .filter(text -> !text.isEmpty())
                .map(chunk -> ServerSentEvent.<String>builder()
                        .event("message")
                        .data(chunk)
                        .build());
    }
}
