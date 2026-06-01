# Hướng dẫn step by step: Phân tích dữ liệu cảm biến IoT bằng Kafka, Spark Streaming và Streamlit

Tài liệu này hướng dẫn chi tiết cách hiểu, chạy và demo project Big Data: **phân tích dữ liệu cảm biến IoT từ thiết bị Nhà thông minh / Thành phố thông minh**.

Mục tiêu là giúp một người khác có thể mở project, hiểu từng thành phần, chạy demo, biết kiểm tra kết quả và biết cách xử lý các lỗi thường gặp.

---

## 1. Project này làm gì?

Project mô phỏng một hệ thống Big Data streaming xử lý dữ liệu cảm biến IoT theo thời gian thực.

Luồng xử lý chính:

```text
IoT Producer -> Kafka topic iot-sensors -> Spark Structured Streaming -> data/analytics -> Streamlit Dashboard
```

Giải thích đơn giản:

1. **IoT Producer** tạo dữ liệu cảm biến giả lập liên tục.
2. **Kafka** nhận dữ liệu cảm biến theo dạng message stream.
3. **Spark Structured Streaming** đọc dữ liệu từ Kafka, phân tích và gắn nhãn cảnh báo.
4. **Parquet files** lưu kết quả xử lý vào thư mục `data/analytics`.
5. **Streamlit Dashboard** đọc dữ liệu đã xử lý và hiển thị biểu đồ, KPI, cảnh báo.

---

## 2. Kiến thức cần hiểu trước khi chạy

### 2.1. Kafka là gì?

Kafka là hệ thống message broker dùng để nhận, lưu tạm và phân phối dữ liệu dạng stream.

Trong project này:

- Kafka đóng vai trò trung gian nhận dữ liệu từ producer.
- Topic dùng trong project là `iot-sensors`.
- Producer gửi từng bản ghi cảm biến vào topic này.
- Spark đọc dữ liệu từ topic này để xử lý.

### 2.2. Spark Structured Streaming là gì?

Spark Structured Streaming là công cụ xử lý dữ liệu streaming theo thời gian thực hoặc gần thời gian thực.

Trong project này Spark sẽ:

- Đọc dữ liệu JSON từ Kafka.
- Parse JSON thành các cột dữ liệu.
- Kiểm tra điều kiện bất thường.
- Gắn nhãn cảnh báo.
- Ghi kết quả ra file Parquet.

### 2.3. Streamlit là gì?

Streamlit là framework Python dùng để làm dashboard nhanh.

Trong project này Streamlit sẽ:

- Đọc file Parquet trong `data/analytics`.
- Hiển thị số lượng records.
- Hiển thị số lượng thiết bị.
- Hiển thị nhiệt độ trung bình, CO2 trung bình, số cảnh báo.
- Hiển thị biểu đồ nhiệt độ và CO2 theo location.
- Hiển thị bảng cảnh báo gần nhất.

### 2.4. Docker Compose là gì?

Docker Compose giúp chạy nhiều container cùng lúc.

Project này dùng Docker Compose để chạy các service:

- Kafka
- Spark master
- Spark worker
- IoT producer
- Spark streaming job
- Streamlit dashboard

Người dùng không cần cài Kafka hoặc Spark trực tiếp trên máy, chỉ cần Docker Desktop.

---

## 3. Cấu trúc thư mục chuẩn của project

Sau khi mở project, thư mục nên có dạng:

```text
bigdata_iot/
├── dashboard/
│   ├── app.py
│   ├── Dockerfile
│   ├── requirements.txt
│   └── test_dashboard_data.py
├── data/
│   ├── analytics/
│   └── checkpoints/
├── docs/
│   └── superpowers/
├── producer/
│   ├── iot_producer.py
│   ├── Dockerfile
│   ├── requirements.txt
│   └── test_iot_producer.py
├── spark/
│   ├── Dockerfile
│   └── jobs/
│       ├── iot_streaming_job.py
│       └── test_iot_streaming_transform.py
├── .gitignore
├── docker-compose.yml
├── README.md
└── step_by_step.md
```

Các thư mục quan trọng:

- `producer/`: chứa chương trình tạo dữ liệu IoT giả lập.
- `spark/`: chứa Spark job xử lý streaming.
- `dashboard/`: chứa dashboard Streamlit.
- `data/`: nơi lưu dữ liệu output và checkpoint.
- `docker-compose.yml`: file điều phối toàn bộ hệ thống.
- `README.md`: mô tả nhanh project.
- `step_by_step.md`: hướng dẫn chi tiết này.

---

## 4. Yêu cầu phần mềm trước khi chạy

Trước khi chạy project, máy cần có:

1. **Docker Desktop**
2. **VS Code** hoặc terminal bất kỳ
3. **PowerShell** trên Windows
4. Kết nối Internet ở lần build đầu tiên để Docker tải image và Spark tải package Kafka connector

Không bắt buộc phải cài:

- Kafka local
- Spark local
- Python local
- Java local

Vì tất cả đã chạy trong Docker container.

---

## 5. Kiểm tra Docker Desktop

Trước khi chạy, mở Docker Desktop và chờ Docker ở trạng thái running.

Sau đó mở PowerShell tại thư mục project:

```powershell
cd /home/khant/bigdata_iot
```

Kiểm tra Docker hoạt động:

```powershell
docker version
```

Nếu Docker hoạt động, lệnh sẽ in ra thông tin Client và Server.

Nếu gặp lỗi dạng:

```text
failed to connect to the docker API
```

thì Docker Desktop chưa bật hoặc chưa chạy xong. Cách xử lý:

1. Mở Docker Desktop.
2. Chờ Docker báo running.
3. Chạy lại `docker version`.

---

## 6. Chạy project lần đầu

Tại thư mục gốc project:

```powershell
cd /home/khant/bigdata_iot
```

Chạy toàn bộ pipeline:

```powershell
docker compose up --build
```

Lệnh này sẽ:

1. Build image cho producer.
2. Build image cho Spark.
3. Build image cho dashboard.
4. Tải image Kafka `apache/kafka:3.7.0` nếu chưa có.
5. Start Kafka.
6. Start Spark master.
7. Start Spark worker.
8. Start producer.
9. Start Spark streaming job.
10. Start dashboard.

Lần đầu chạy có thể mất vài phút vì Docker cần tải image và Spark cần tải package Kafka connector.

---

## 7. Dấu hiệu project chạy đúng

Khi chạy thành công, terminal sẽ có các dấu hiệu sau.

### 7.1. Kafka healthy

Có thể kiểm tra bằng lệnh ở terminal khác:

```powershell
docker compose ps
```

Kết quả mong đợi có dòng Kafka kiểu:

```text
iot-kafka   apache/kafka:3.7.0   Up ... (healthy)
```

Ý nghĩa:

- Kafka đã chạy.
- Healthcheck đã pass.
- Các service khác có thể kết nối vào Kafka.

### 7.2. Producer đang tạo dữ liệu

Trong log Docker Compose sẽ thấy các dòng JSON như:

```json
{"device_id":"smart_home-011","device_type":"smart_home","location":"home_bedroom","temperature":37.85,"humidity":71.25,"light":659.62,"motion":1,"co2":1279.01,"energy":9.97,"timestamp":"2026-05-27T09:10:07.517099+00:00"}
```

Ý nghĩa:

- Producer đang gửi dữ liệu IoT vào Kafka.
- Mỗi dòng là một sự kiện cảm biến.

### 7.3. Spark streaming đang chạy

Kiểm tra bằng:

```powershell
docker compose ps
```

Kết quả mong đợi:

```text
iot-spark-streaming   Up ...
```

Nếu thấy:

```text
iot-spark-streaming   Exited (1)
```

thì Spark job bị lỗi, xem phần xử lý lỗi ở cuối tài liệu.

### 7.4. Có dữ liệu trong thư mục analytics

Sau khi chạy khoảng 1-2 phút, kiểm tra:

```powershell
ls -lah data/analytics
```

Kết quả mong đợi có các file dạng:

```text
part-00000-...snappy.parquet
_spark_metadata
```

Ý nghĩa:

- Spark đã đọc được Kafka.
- Spark đã xử lý dữ liệu.
- Spark đã ghi output ra Parquet.

### 7.5. Dashboard mở được

Mở trình duyệt:

```text
http://localhost:8501
```

Kết quả mong đợi:

- Trang Streamlit mở được.
- Có tiêu đề dashboard IoT.
- Có KPI như Records, Devices, Avg Temp, Avg Humidity, Avg CO2, Alerts.
- Có biểu đồ temperature/CO2.
- Có bảng Recent Alerts.
- Có bảng Latest Records.

---

## 8. Giải thích dữ liệu IoT được tạo ra

File chính:

```text
producer/iot_producer.py
```

Producer tạo dữ liệu có các field:

| Field | Ý nghĩa |
|---|---|
| `device_id` | Mã thiết bị cảm biến |
| `device_type` | Loại thiết bị: smart_home hoặc smart_city |
| `location` | Vị trí đặt thiết bị |
| `temperature` | Nhiệt độ |
| `humidity` | Độ ẩm |
| `light` | Cường độ ánh sáng |
| `motion` | Có chuyển động hay không, giá trị 0 hoặc 1 |
| `co2` | Nồng độ CO2 |
| `energy` | Điện năng tiêu thụ |
| `timestamp` | Thời điểm tạo dữ liệu |

Các location mẫu:

```text
home_living_room
home_kitchen
home_bedroom
city_center
smart_parking
traffic_crossroad
```

Nếu location bắt đầu bằng `home`, device type là `smart_home`.
Nếu location thuộc khu vực thành phố, device type là `smart_city`.

---

## 9. Giải thích rule cảnh báo

Spark job nằm ở:

```text
spark/jobs/iot_streaming_job.py
```

Project dùng rule đơn giản để phát hiện bất thường.

| Điều kiện | Alert |
|---|---|
| `temperature > 35` | `HIGH_TEMPERATURE` |
| `co2 > 1500` | `HIGH_CO2` |
| `energy > 9` | `HIGH_ENERGY` |
| Không có điều kiện nào đúng | `NORMAL` |

Thứ tự ưu tiên:

1. Kiểm tra nhiệt độ cao trước.
2. Nếu nhiệt độ không cao, kiểm tra CO2 cao.
3. Nếu CO2 không cao, kiểm tra energy cao.
4. Nếu không bất thường, gắn `NORMAL`.

Ví dụ:

```text
temperature = 38, co2 = 1600, energy = 10
```

Kết quả là:

```text
HIGH_TEMPERATURE
```

Vì rule nhiệt độ được kiểm tra trước.

---

## 10. Giải thích Spark streaming job

Spark job làm các bước sau:

1. Tạo SparkSession.
2. Kết nối Kafka tại `kafka:29092`.
3. Subscribe topic `iot-sensors`.
4. Đọc message Kafka dạng binary.
5. Cast value sang string.
6. Parse JSON theo schema.
7. Tạo cột `alert` dựa trên rule.
8. Tạo cột `event_time` từ timestamp.
9. Ghi kết quả ra Parquet.
10. Lưu checkpoint để Spark quản lý streaming state.

Output path trong container:

```text
/opt/spark-data/analytics
```

Do Docker volume map với host:

```text
./data:/opt/spark-data
```

nên trên máy thật sẽ thấy output ở:

```text
data/analytics
```

---

## 11. Giải thích dashboard

File chính:

```text
dashboard/app.py
```

Dashboard làm các bước:

1. Đọc tất cả file `.parquet` trong `/app/data/analytics`.
2. Ghép dữ liệu thành một DataFrame Pandas.
3. Tính KPI.
4. Vẽ biểu đồ bằng Plotly.
5. Hiển thị bảng alerts và records.

Đường dẫn trong container dashboard:

```text
/app/data/analytics
```

Do Docker volume map:

```text
./data:/app/data
```

nên dashboard đọc cùng dữ liệu Spark đã ghi ra.

---

## 12. Giải thích docker-compose.yml

File chính:

```text
docker-compose.yml
```

Trong file này có 6 service.

### 12.1. kafka

```yaml
kafka:
  image: apache/kafka:3.7.0
```

Kafka chạy bằng official Apache Kafka image.

Kafka có 2 listener chính:

- `PLAINTEXT://kafka:29092`: dùng cho container nội bộ kết nối Kafka.
- `EXTERNAL://localhost:9092`: dùng nếu máy host muốn kết nối Kafka từ ngoài Docker.

Trong project này producer và Spark dùng:

```text
kafka:29092
```

### 12.2. spark-master

Spark master quản lý Spark cluster.

Port:

```text
7077: Spark master endpoint
8080: Spark master UI
```

Spark UI mở tại:

```text
http://localhost:8080
```

### 12.3. spark-worker

Spark worker kết nối vào Spark master:

```text
spark://spark-master:7077
```

Worker là nơi thực thi task Spark.

### 12.4. producer

Producer build từ thư mục:

```text
producer/
```

Biến môi trường:

```text
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
KAFKA_TOPIC=iot-sensors
```

Producer chỉ start sau khi Kafka healthy.

### 12.5. spark-streaming

Spark streaming build từ thư mục:

```text
spark/
```

Chạy lệnh:

```text
/opt/spark/bin/spark-submit
```

Package quan trọng:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
```

Package này giúp Spark đọc Kafka.

### 12.6. dashboard

Dashboard build từ thư mục:

```text
dashboard/
```

Port:

```text
8501:8501
```

Mở dashboard tại:

```text
http://localhost:8501
```

---

## 13. Quy trình demo đề tài

Khi demo cho giảng viên hoặc người khác, làm theo thứ tự sau.

### Bước 1: Mở project

Mở VS Code tại thư mục:

```text
C:\Users\tct31\project\bigdata_iot
```

Chỉ ra cấu trúc project:

```text
producer/      tạo dữ liệu IoT
kafka          nằm trong docker-compose.yml
spark/         xử lý streaming
dashboard/     hiển thị kết quả
data/          lưu output
```

### Bước 2: Giải thích kiến trúc

Nói ngắn gọn:

```text
Producer tạo dữ liệu cảm biến IoT và gửi vào Kafka. Spark Structured Streaming đọc dữ liệu từ Kafka, xử lý rule cảnh báo và ghi kết quả ra Parquet. Streamlit dashboard đọc Parquet để hiển thị KPI, biểu đồ và cảnh báo.
```

### Bước 3: Chạy hệ thống

Trong terminal:

```powershell
docker compose up --build
```

Chờ các service chạy.

### Bước 4: Kiểm tra container

Mở terminal khác:

```powershell
docker compose ps
```

Giải thích:

- Kafka healthy nghĩa là message broker chạy ổn.
- Producer Up nghĩa là dữ liệu đang được tạo.
- Spark streaming Up nghĩa là job xử lý đang chạy.
- Dashboard Up nghĩa là UI đã sẵn sàng.

### Bước 5: Kiểm tra output

```powershell
Get-ChildItem .\data\analytics
```

Nếu có file Parquet, nói:

```text
Đây là dữ liệu đã được Spark xử lý và ghi ra storage dạng Parquet, một định dạng cột phổ biến trong Big Data.
```

### Bước 6: Mở dashboard

Mở:

```text
http://localhost:8501
```

Giải thích từng phần:

- Records: tổng số bản ghi đã xử lý.
- Devices: số thiết bị khác nhau.
- Avg Temp: nhiệt độ trung bình.
- Avg Humidity: độ ẩm trung bình.
- Avg CO2: CO2 trung bình.
- Alerts: số bản ghi bất thường.
- Temperature chart: biến động nhiệt độ theo thời gian.
- CO2 chart: biến động CO2 theo thời gian.
- Recent Alerts: các cảnh báo gần nhất.
- Latest Records: các bản ghi cảm biến mới nhất.

### Bước 7: Kết luận demo

Có thể nói:

```text
Project đã mô phỏng được pipeline Big Data streaming hoàn chỉnh: ingest dữ liệu IoT qua Kafka, xử lý bằng Spark Structured Streaming, lưu kết quả dạng Parquet và trực quan hóa bằng Streamlit dashboard.
```

---

## 14. Cách dừng hệ thống

Khi demo xong, dừng bằng:

```powershell
docker compose down
```

Lệnh này dừng và xóa container, nhưng không xóa dữ liệu trong thư mục `data/`.

Nếu muốn chạy lại từ đầu nhưng giữ image Docker:

```powershell
docker compose up --build
```

Nếu muốn xóa dữ liệu output cũ, có thể xóa thủ công thư mục:

```text
data/analytics
data/checkpoints
```

Sau đó chạy lại pipeline.

---

## 15. Các lỗi thường gặp và cách sửa

### Lỗi 1: Docker Desktop chưa chạy

Dấu hiệu:

```text
failed to connect to the docker API
```

Nguyên nhân:

- Docker Desktop chưa mở.
- Docker Desktop đang start nhưng chưa ready.

Cách sửa:

1. Mở Docker Desktop.
2. Chờ Docker báo running.
3. Chạy lại:

```powershell
docker compose up --build
```

### Lỗi 2: Port 8501 bị chiếm

Dấu hiệu:

```text
Bind for 0.0.0.0:8501 failed: port is already allocated
```

Nguyên nhân:

- Có container hoặc ứng dụng khác đang dùng port 8501.

Cách sửa nhanh:

```powershell
docker compose down
```

Sau đó chạy lại:

```powershell
docker compose up --build
```

Nếu vẫn lỗi, đổi port trong `docker-compose.yml`:

```yaml
ports:
  - "8502:8501"
```

Sau đó mở:

```text
http://localhost:8502
```

### Lỗi 3: Port 8080 bị chiếm

Dấu hiệu:

```text
Bind for 0.0.0.0:8080 failed
```

Nguyên nhân:

- Có ứng dụng khác dùng port 8080.

Cách sửa:

Trong `docker-compose.yml`, đổi Spark UI port:

```yaml
ports:
  - "7077:7077"
  - "8081:8080"
```

Sau đó mở Spark UI tại:

```text
http://localhost:8081
```

### Lỗi 4: Kafka chưa healthy

Dấu hiệu:

```text
kafka Waiting
```

hoặc service khác chờ Kafka quá lâu.

Cách kiểm tra:

```powershell
docker compose logs kafka
```

Cách sửa thường dùng:

```powershell
docker compose down
docker compose up --build
```

Nếu Docker Desktop vừa mới bật, chờ thêm một lúc rồi chạy lại.

### Lỗi 5: Spark streaming bị Exited (1)

Dấu hiệu:

```text
iot-spark-streaming   Exited (1)
```

Cách xem lỗi:

```powershell
docker compose logs spark-streaming
```

Một lỗi từng gặp:

```text
FileNotFoundException: /home/spark/.ivy2/cache/...
```

Nguyên nhân:

- Spark user không có thư mục hoặc quyền ghi Ivy cache để tải package Kafka connector.

Cách sửa đã có trong project:

```dockerfile
RUN mkdir -p /opt/spark-data/analytics /opt/spark-data/checkpoints /opt/spark/jobs /home/spark/.ivy2 && chmod -R 777 /opt/spark-data /opt/spark/jobs /home/spark/.ivy2
```

Sau khi sửa Dockerfile, chạy lại:

```powershell
docker compose up --build
```

### Lỗi 6: Không thấy dữ liệu trong dashboard

Dấu hiệu:

Dashboard hiện:

```text
Waiting for Spark analytics output...
```

Nguyên nhân có thể:

- Spark streaming chưa ghi dữ liệu.
- Producer chưa gửi dữ liệu.
- Kafka chưa ready.
- Cần chờ thêm vài chục giây.

Cách kiểm tra:

```powershell
docker compose ps
Get-ChildItem .\data\analytics
```

Nếu `data/analytics` chưa có file Parquet, xem log Spark:

```powershell
docker compose logs spark-streaming
```

Nếu producer không in JSON, xem log producer:

```powershell
docker compose logs producer
```

### Lỗi 7: Lần đầu chạy Spark tải package lâu

Dấu hiệu:

Log dừng lâu ở phần tải Maven package:

```text
downloading https://repo1.maven.org/...
```

Nguyên nhân:

- Spark đang tải Kafka connector lần đầu.
- Mạng chậm.

Cách xử lý:

- Chờ thêm vài phút.
- Đảm bảo có Internet.
- Không tắt terminal khi Spark đang tải package.

---

## 16. Kiểm tra nhanh toàn bộ project

Sau khi chạy:

```powershell
docker compose up --build
```

Mở terminal khác và chạy checklist:

```powershell
docker compose ps
```

Kỳ vọng:

```text
kafka              Up ... healthy
producer           Up ...
spark-master       Up ...
spark-worker       Up ...
spark-streaming    Up ...
dashboard          Up ...
```

Kiểm tra output:

```powershell
Get-ChildItem .\data\analytics
```

Kỳ vọng:

```text
_spark_metadata
part-00000-...snappy.parquet
```

Mở dashboard:

```text
http://localhost:8501
```

Kỳ vọng:

- Dashboard không còn chờ dữ liệu.
- Có KPI và bảng records.

---

## 17. Nếu muốn chạy lại sạch từ đầu

Dừng container:

```powershell
docker compose down
```

Xóa dữ liệu output cũ nếu muốn:

```powershell
Remove-Item -Recurse -Force .\data\analytics
Remove-Item -Recurse -Force .\data\checkpoints
```

Tạo lại thư mục trống nếu cần:

```powershell
New-Item -ItemType Directory -Force .\data\analytics
New-Item -ItemType Directory -Force .\data\checkpoints
```

Chạy lại:

```powershell
docker compose up --build
```

Lưu ý: Không bắt buộc xóa dữ liệu cũ. Chỉ làm nếu muốn demo từ đầu thật sạch.

---

## 18. Nội dung có thể trình bày trong báo cáo

### 18.1. Mục tiêu đề tài

Xây dựng pipeline Big Data để thu thập, xử lý và trực quan hóa dữ liệu cảm biến IoT từ môi trường nhà thông minh và thành phố thông minh.

### 18.2. Công nghệ sử dụng

| Công nghệ | Vai trò |
|---|---|
| Docker Compose | Điều phối nhiều service |
| Apache Kafka | Message broker cho dữ liệu streaming |
| Python Producer | Sinh dữ liệu IoT giả lập |
| Apache Spark Structured Streaming | Xử lý dữ liệu streaming |
| Parquet | Lưu dữ liệu analytics dạng cột |
| Streamlit | Xây dashboard trực quan |
| Pandas | Xử lý dữ liệu trong dashboard |
| Plotly | Vẽ biểu đồ |

### 18.3. Kết quả đạt được

- Tạo được dữ liệu IoT liên tục.
- Đưa dữ liệu vào Kafka topic `iot-sensors`.
- Spark đọc dữ liệu từ Kafka theo streaming.
- Gắn nhãn cảnh báo theo rule.
- Ghi kết quả ra Parquet.
- Dashboard hiển thị KPI, biểu đồ và cảnh báo.
- Toàn bộ hệ thống chạy được bằng một lệnh Docker Compose.

### 18.4. Hướng phát triển thêm

Nếu muốn nâng cấp project, có thể thêm:

- Lưu dữ liệu vào PostgreSQL, Cassandra hoặc Elasticsearch.
- Thêm machine learning để phát hiện anomaly thay vì rule cố định.
- Thêm Kafka topic riêng cho alerts.
- Thêm dashboard filter theo thời gian, location, device type.
- Deploy lên cloud.
- Thêm dữ liệu thật từ API hoặc thiết bị IoT thật.

---

## 19. Lệnh tóm tắt cần nhớ

Chạy project:

```powershell
docker compose up --build
```

Kiểm tra service:

```powershell
docker compose ps
```

Xem log Kafka:

```powershell
docker compose logs kafka
```

Xem log producer:

```powershell
docker compose logs producer
```

Xem log Spark streaming:

```powershell
docker compose logs spark-streaming
```

Kiểm tra output:

```powershell
Get-ChildItem .\data\analytics
```

Mở dashboard:

```text
http://localhost:8501
```

Mở Spark UI:

```text
http://localhost:8080
```

Dừng project:

```powershell
docker compose down
```

---

## 20. Kết luận

Project này là một pipeline Big Data streaming hoàn chỉnh ở mức demo/local.

Nó thể hiện đầy đủ các bước quan trọng của một hệ thống xử lý dữ liệu IoT:

1. Sinh dữ liệu cảm biến.
2. Đẩy dữ liệu vào message broker.
3. Xử lý streaming bằng Spark.
4. Lưu dữ liệu analytics.
5. Hiển thị kết quả bằng dashboard.

Đây là cấu trúc phù hợp để demo đề tài Big Data vì người xem có thể thấy rõ dữ liệu đi từ producer qua Kafka, được Spark xử lý, rồi xuất hiện trên dashboard theo thời gian gần thực.
