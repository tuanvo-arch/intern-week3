# 📊 Airflow ETL Project: Place Metrics

Dự án này là một quy trình ETL (Extract - Transform - Load) tự động sử dụng **Apache Airflow** và **PostgreSQL**.

**Quy trình xử lý:**
1.  **Extract:** Lấy dữ liệu giả lập từ API.
2.  **Transform:** Tính điểm đánh giá trung bình (Average Rating).
3.  **Load:** Lưu kết quả vào Database PostgreSQL.

---

## 📂 1. Cấu trúc thư mục

Để code chạy đúng, bạn cần đặt 2 file Python vào thư mục `dags` của Airflow:

```text
airflow-docker/
├── dags/
│   ├── place_metric_ingestion.py   # File DAG chính
│   └── place_api.py                # File API giả lập
├── docker-compose.yaml
└── README.md
````

-----

## 🛠 2. Cài đặt & Cấu hình

### Bước 1: Tạo bảng trong Database

Chạy câu lệnh SQL sau trong PostgreSQL (container `postgres_dw`) để tạo bảng lưu trữ:

```sql
CREATE TABLE IF NOT EXISTS daily_metrics (
    metric_date DATE PRIMARY KEY,
    average_rating FLOAT,
    places_count INT,
    updated_at TIMESTAMP
);
```

### Bước 2: Cấu hình Airflow Connection

Vào giao diện Airflow (**Admin** -\> **Connections**) và tạo kết nối mới:

  * **Connection Id:** `my_postgres_conn`
  * **Connection Type:** `Postgres`
  * **Host:** `postgres_dw`
  * **Schema:** `dw`
  * **Login:** `airflow`
  * **Password:** `airflow`
  * **Port:** `5432`

👉 Bấm **Test** để kiểm tra, sau đó bấm **Save**.

-----

## 🚀 3. Hướng dẫn chạy

1.  **Khởi động Airflow:**

    ```bash
    docker-compose up -d
    ```

2.  **Truy cập giao diện:**

      * Mở trình duyệt: `http://localhost:8080`
      * Đăng nhập (mặc định user/pass là `airflow`/`airflow`).

3.  **Kích hoạt DAG:**

      * Tìm DAG tên: **`place_metric_ingestion`**.
      * Bật nút **ON** (Unpause).
      * Bấm nút **Play (▶)** -\> **Trigger DAG**.

-----

## 🔎 4. Kiểm tra kết quả

Sau khi các Task chạy xong (hiện màu xanh lá cây), bạn kiểm tra dữ liệu trong Database:

```sql
SELECT * FROM daily_metrics;
```

**Kết quả mong đợi:**
| metric\_date | average\_rating | places\_count | updated\_at |
| :--- | :--- | :--- | :--- |
| 2025-12-10 | 3.5 | 45 | 2025-12-10 14:30:00 |

```
```