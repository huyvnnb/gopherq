# GopherQueue

GopherQueue (Gopherq) là một hệ thống xử lý tác vụ bất đồng bộ (Asynchronous Task Processing System) được xây dựng bằng Go (Golang) và sử dụng RabbitMQ làm Message Broker. Hệ thống giúp tách các tác vụ tốn thời gian (ví dụ: gửi email, tạo báo cáo) khỏi luồng xử lý chính của ứng dụng, tăng tốc độ phản hồi và cải thiện độ tin cậy.

## Kiến trúc

Dự án triển khai mô hình Producer-Consumer với các thành phần chính:

- **Producer**: Nhận yêu cầu (qua gRPC) và đẩy Job bền vững vào hàng đợi (Queue).
- **RabbitMQ (Message Broker)**: Quản lý exchange, queue và lưu trữ message một cách bền vững (durable, persistent).
- **Worker**: Tiêu thụ Job từ Queue, xử lý trong Worker Pool và quản lý retry/ACK/NACK.

Sơ đồ đơn giản:

Producer (gRPC) -> RabbitMQ (Exchange/Queue) -> Worker Pool (Go concurrency)

## Công nghệ

- Golang (>= 1.20)
- RabbitMQ (AMQP)
- gRPC / Protobuf
- Thư viện AMQP cho Go: `github.com/rabbitmq/amqp091-go`
- Docker / Docker Compose (chạy RabbitMQ nhanh chóng)

## Yêu cầu

- Go 1.20+
- Docker & Docker Compose (để chạy RabbitMQ nếu muốn)

## Cài đặt & Khởi động

1. Lấy dependency:

```bash
go mod tidy
```

2. Khởi động RabbitMQ bằng Docker Compose (từ thư mục dự án):

```bash
docker-compose up -d
```

Truy cập Management Dashboard: http://localhost:15672 (user: `user`, password: `password`)

3. Nếu thay đổi `.proto`, tạo lại code gRPC/protobuf:

```bash
protoc --go_out=. --go_opt=paths=source_relative \
	--go-grpc_out=. --go-grpc_opt=paths=source_relative \
	api/proto/job_submission.proto
```

## Chạy hệ thống (minh họa)

Hệ thống có ba thành phần chính: `worker`, `producer`, `client`.

1. Chạy `worker` (Terminal 1) — worker phải chạy trước để tiêu thụ Job:

```bash
go run cmd/worker/main.go
```

2. Chạy `producer` (Terminal 2) — producer khởi tạo gRPC server:

```bash
go run cmd/producer/main.go
```

3. Gửi Job từ `client` (Terminal 3):

```bash
go run cmd/client/main.go
```

Kiểm tra:

- Terminal 2 sẽ hiển thị Job được gửi qua gRPC.
- Terminal 1 (worker) sẽ nhận và xử lý Job.
- RabbitMQ Dashboard sẽ hiển thị thay đổi ở các hàng đợi (Ready / Unacked).

## Kiểm thử (Testing)

Dự án có unit test cho các logic cốt lõi như Graceful Shutdown và Retry Logic (một số test không cần kết nối RabbitMQ thật).

Chạy tất cả test:

```bash
go test ./... -v
```

Kiểm tra coverage:

```bash
go test ./... -coverprofile=coverage.out
go tool cover -html=coverage.out
```

## Tính bền vững (Durability)

Hệ thống được thiết kế để giảm thiểu mất mát Job:

- **Durable Exchange & Queue**: cấu trúc hàng đợi tồn tại sau khi RabbitMQ khởi động lại.
- **Persistent Messages**: Job được lưu vào đĩa của RabbitMQ.
- **ACK / NACK Logic**: Worker chỉ xóa message khi xử lý thành công; thất bại sẽ NACK và cho thử lại theo chính sách.
- **Graceful Shutdown**: Worker dùng `context` và `sync.WaitGroup` để đợi các job đang chạy hoàn thành trước khi thoát.

## Cấu trúc thư mục chính

- `cmd/producer` — gRPC server (Producer)
- `cmd/worker` — worker tiêu thụ và xử lý job
- `cmd/client` — ví dụ client gửi job
- `api/proto` — file .proto và code sinh tự động
- `internal` — logic nội bộ, service, infra, workerpool, etc.

## Góp phần & Phát triển

Nếu bạn muốn đóng góp, hãy mở issue hoặc gửi pull request. Một số hướng phát triển gợi ý:

- Thêm ví dụ cấu hình retry/backoff chi tiết.
- Hỗ trợ nhiều loại job và routing keys.
- Thêm metrics/observability (Prometheus, Grafana).

