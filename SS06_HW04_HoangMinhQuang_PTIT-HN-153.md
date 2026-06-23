Nội dung Prompt học tập kiến thức kỹ thuật nâng cao
[Role] Bạn là một Chuyên gia Lập trình Reactive (Reactive Programming Expert) và là một Giảng viên Kỹ thuật cao cấp.

[Context] Tôi cần tích hợp hệ thống SpeedyCart với API vận chuyển của bên thứ ba. Để tối ưu hiệu năng, tôi cần chuyển đổi từ RestTemplate truyền thống sang sử dụng WebClient (Spring WebFlux) để thực hiện gọi API bất đồng bộ (Asynchronous/Non-blocking).

[Task] Hãy thực hiện các yêu cầu sau:

Level-based Explanation: Giải thích cơ chế hoạt động của WebClient ở 2 cấp độ:

Cấp độ 1 (Beginner): Dùng phép ẩn dụ thực tế (như phục vụ tại nhà hàng) để giải thích Non-blocking.

Cấp độ 2 (Senior): Giải thích sâu bản chất kỹ thuật bằng các thuật ngữ: Event Loop, Reactive Streams, Mono/Flux.

Comparative Analysis: Lập bảng so sánh chi tiết giữa RestTemplate (Blocking) và WebClient (Non-blocking) theo tiêu chí: Cơ chế luồng (Thread), Tiêu thụ RAM và Khả năng xử lý 10,000 requests đồng thời. (Vui lòng dùng chữ thuần, không dùng công thức ký hiệu toán học phức tạp).

Practical Examples: Viết class Java DeliveryIntegrationService dùng WebClient để gửi thông tin đơn hàng qua POST request. Cấu hình Connection Timeout 5 giây, cơ chế tự động Retry 3 lần khi lỗi mạng/timeout và ghi log bằng @Slf4j.

[Constraint] Câu trả lời ngắn gọn, đi thẳng vào bản chất kỹ thuật định dạng Markdown scannable sạch sẽ.

Minh chứng chạy thực tế
1. Giải thích cơ chế hoạt động đa cấp độ
Cấp độ 1: Dành cho người mới bắt đầu (Phản phác quy chân)
Hãy tưởng tượng bạn vào một nhà hàng:

Kiểu cũ (RestTemplate - Blocking): Mỗi bàn ăn được phục vụ bởi 1 bồi bàn riêng biệt. Khi bồi bàn đưa thực đơn xuống bếp nấu, anh ta phải đứng im trong bếp đợi đầu bếp nấu xong (mất 15 phút) rồi mới mang món ra cho bạn. Trong 15 phút đó, anh ta không thể phục vụ ai khác. Nếu nhà hàng có 50 bồi bàn, khi có 51 khách, người khách cuối cùng phải đứng đợi ngoài cửa.

Kiểu mới (WebClient - Non-blocking): Nhà hàng chỉ cần 2-3 bồi bàn chạy vòng quanh. Bồi bàn ghi món của bạn, thảy vào bếp rồi ngay lập tức chạy sang bàn khác ghi món tiếp. Khi bếp nấu xong món của bạn, chuông reo báo hiệu, bồi bàn sẽ quay lại lấy món và lướt đến bàn bạn. Không ai phải đứng im chờ đợi một cách lãng phí.

Cấp độ 2: Dành cho Senior Developer (Deep Dive)
WebClient vận hành dựa trên kiến trúc hướng sự kiện (Event-driven) sử dụng thư viện mạng Netty:

Event Loop: Thay vì mô hình "One-Thread-Per-Request" của Tomcat, Netty chạy một số lượng rất ít luồng (thường bằng số nhân CPU) gọi là Event Loop Thread. Các luồng này liên tục lặp để xử lý các sự kiện I/O.

Non-blocking Call: Khi WebClient gửi một HTTP Request đi, nó không block luồng hiện tại để chờ phản hồi I/O từ mạng, mà nó chỉ đăng ký một callback (sự kiện) nhận phản hồi rồi nhường luồng Event Loop đi xử lý việc khác. Khi dữ liệu từ bên thứ ba trả về, OS sẽ thông báo cho Event Loop thức dậy để xử lý tiếp dữ liệu thông qua kênh dẫn (Channel).

Mono và Flux: Đây là các triển khai của cấu trúc Reactive Streams. Mono<T> đại diện cho một luồng dữ liệu bất đồng bộ trả về tối đa 1 phần tử (phù hợp cho các lệnh gọi API đơn lẻ). Flux<T> đại diện cho luồng phát ra từ 0 đến N phần tử. Chúng tuân theo cơ chế đẩy (Push-model) và chỉ thực sự chạy khi có đối tượng đăng ký (subscribe()).

### 2. Bảng so sánh giữa RestTemplate và WebClient

| Tiêu chí | RestTemplate (Blocking) | WebClient (Non-blocking) |
| :--- | :--- | :--- |
| **Cơ chế luồng (Thread)** | Mỗi request chiếm hẳn 1 luồng riêng từ Thread Pool cho đến khi có phản hồi. | Số luồng cố định (Event Loop), luồng được giải phóng ngay sau khi bắn request. |
| **Tiêu thụ tài nguyên (RAM)** | Rất cao, vì mỗi luồng (Thread) trong Java tiêu tốn mặc định khoảng 1MB bộ nhớ đệm (Stack size). | Rất thấp, vì chỉ duy trì số lượng luồng tối thiểu, dữ liệu truyền đi dưới dạng luồng byte nhỏ. |
| **Xử lý 10,000 requests** | Hệ thống dễ sập nguồn (OutOfMemory) hoặc nghẽn hàng đợi do vượt quá số lượng giới hạn Thread của Server. | Xử lý mượt mà, Requests được xếp vào hàng đợi sự kiện và tiêu tốn rất ít RAM để duy trì kết nối. |

3. Practical Examples: Class DeliveryIntegrationService.java
package com.speedycart.service;

import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ConnectTimeoutException;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class DeliveryIntegrationService {

    private final WebClient webClient;

    public DeliveryIntegrationService(WebClient.Builder webClientBuilder) {
        // Cấu hình mạng Netty phía dưới với Connection Timeout = 5 giây
        reactor.netty.http.client.HttpClient httpClient = reactor.netty.http.client.HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000) // 5 giây kết nối
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(5, TimeUnit.SECONDS))  // 5 giây đọc dữ liệu
                        .addHandlerLast(new WriteTimeoutHandler(5, TimeUnit.SECONDS))); // 5 giây ghi dữ liệu

        this.webClient = webClientBuilder
                .baseUrl("https://api.vanchuyen-doitac.com") // URL giả định của API vận chuyển
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }

    /**
     * Gửi thông tin đơn hàng sang bên vận chuyển một cách bất đồng bộ (Non-blocking)
     */
    public Mono<String> sendDeliveryOrder(Object deliveryOrderRequest) {
        log.info("Bắt đầu chuẩn bị gửi đơn hàng sang đơn vị vận chuyển đối tác bất đồng bộ.");

        return this.webClient.post()
                .uri("/v1/orders")
                .bodyValue(deliveryOrderRequest)
                .retrieve()
                .bodyToMono(String.class)
                // Cấu hình cơ chế tự động Retry 3 lần khi gặp lỗi mạng/timeout
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(2)) // Retry tối đa 3 lần, mỗi lần cách nhau tăng dần từ 2 giây
                        .filter(throwable -> throwable instanceof ConnectTimeoutException || throwable instanceof java.util.concurrent.TimeoutException)
                        .doBeforeRetry(retrySignal -> log.warn("Gặp lỗi Timeout/Mạng khi gọi API vận chuyển. Tiến hành thử lại lần thứ: {}", retrySignal.totalRetries() + 1))
                )
                .doOnSuccess(response -> log.info("Đồng bộ đơn hàng sang bên vận chuyển thành công! Kết quả: {}", response))
                .doOnError(error -> log.error("Đã thử lại 3 lần nhưng gọi API vận chuyển vẫn thất bại. Lý do: {}", error.getMessage()));
    }
}