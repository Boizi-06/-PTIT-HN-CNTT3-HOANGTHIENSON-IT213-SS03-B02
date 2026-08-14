# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Báo cáo phân tích nguyên nhân lỗi cốt lõi

Đoạn mã nguồn ban đầu của học viên:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

### ❌ Nguyên nhân 1: Thiếu thuộc tính `produces = MediaType.TEXT_EVENT_STREAM_VALUE`
- Khi không khai báo `produces` trong `@GetMapping`, Spring WebFlux/Spring MVC sẽ mặc định coi kiểu trả về là `application/json` (hoặc `text/plain`).
- Với `Content-Type: application/json`, bộ mã hóa HTTP (HttpMessageWriter / Jackson) sẽ **thu thập (buffer) toàn bộ các phần tử phát ra từ `Flux`** cho đến khi stream hoàn tất, sau đó gom thành một mảng JSON array duy nhất rồi mới gửi về client.
- **Hậu quả:** Dữ liệu không được stream ngay lập tức. Client phải đứng chờ đúng 20 giây cho đến khi AI sinh xong toàn bộ văn bản mới nhận được phản hồi một lần duy nhất (Blocking behavior).

### ❌ Nguyên nhân 2: Tiềm ẩn nguy cơ ném lỗi `NullPointerException` tại từng Chunk
- Lệnh gọi `response.getResult().getOutput().getText()` (hoặc `.getContent()`) không kiểm tra `null`. 
- Trong stream của Spring AI / LLM, một số chunk đầu tiên (metadata/role initialization) hoặc chunk kết thúc có thể chứa `result` hoặc `output` bằng `null`. Trong Reactive Streams (`Flux`), việc phát ra một phần tử `null` qua phương thức `.map()` sẽ lập tức ném ra ngoại lệ `NullPointerException` và làm **gãy đột ngột luồng stream (Stream Terminated)**.

---

## 2. Giải trình kỹ thuật về Cơ chế Stream SSE (Server-Sent Events)

### 2.1. Server-Sent Events (SSE) hoạt động như thế nào?
- **Server-Sent Events (SSE)** là công nghệ cho phép Server đẩy dữ liệu cập nhật theo thời gian thực đến Client thông qua một kết nối HTTP duy nhất (Persistent HTTP Connection).
- Header phản hồi bắt buộc của SSE:
  ```http
  HTTP/1.1 200 OK
  Content-Type: text/event-stream
  Cache-Control: no-cache
  Connection: keep-alive
  ```
- Định dạng dữ liệu SSE tuân theo cấu trúc đệm dòng (Line-buffered format):
  ```text
  data: Chuỗi_chữ_1

  data: Chuỗi_chữ_2

  ```

---

### 2.2. Sự khác biệt giữa Blocking JSON vs Reactive SSE Stream trong Spring

```
❌ [Mã nguồn cũ (Blocking application/json)]
Client ──(Request)──► Controller ──► LLM Generating (20s) ──► (Buffer gom 100% dữ liệu) ──► Client nhận toàn bộ (20s)

✅ [Mã nguồn mới (SSE Stream text/event-stream)]
Client ──(Request)──► Controller ──► Chunk 1 ──(flush)──► Client hiển thị chữ 1 (0.2s)
                                  ──► Chunk 2 ──(flush)──► Client hiển thị chữ 2 (0.4s)
                                  ──► ...
```

- Khi khai báo `produces = MediaType.TEXT_EVENT_STREAM_VALUE`, Spring Framework kích hoạt bộ mã hóa `ServerSentEventHttpMessageWriter`.
- Mỗi khi `Flux` phát ra 1 phần tử (1 token/word từ LLM), Spring sẽ lập tức đóng gói phần tử đó thành một event frame `data: ...\n\n` và gọi lệnh **`flush()` trực tiếp xuống hạ tầng TCP Socket**, đẩy chữ về màn hình Client ngay tức thì mà không hề bị đệm (buffering).

---

## 3. Mã nguồn Java Controller tối ưu hoàn chỉnh (`StreamChatController.java`)

```java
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
     * Chuẩn 1: Stream chuỗi Text trực tiếp theo MediaType.TEXT_EVENT_STREAM_VALUE.
     * Giải quyết triệt để lỗi blocking 20 giây và ngăn ngừa NullPointerException.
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
     * Chuẩn 2 (Nâng cao): Trả về dạng ServerSentEvent<String> wrapper.
     * Giúp bổ sung tên Event, ID, Retry interval thích hợp cho các Client EventSource nâng cao.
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
```
