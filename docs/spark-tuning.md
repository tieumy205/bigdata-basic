# Đo từng thay đổi của pipeline Spark

Chạy tuần tự trên dữ liệu tháng 1 và 2 năm 2025, với 4 lõi vật lý, 8 CPU logic và PySpark 4.3.0. Mỗi dòng dùng một phiên Spark mới, một thư mục đầu ra riêng và cùng quy tắc 100 µg/m³ trong ít nhất 12 giờ. Đồng hồ bắt đầu sau khi tạo phiên và kết thúc sau kiểm toán. Mỗi cấu hình chạy một lượt, không xóa cache hệ điều hành giữa các lượt.

| Thay đổi tích lũy | Master | Phân vùng shuffle | Đọc, lọc, ghép và ghi bảng giờ (s) | Tổng gồm kiểm toán (s) |
| --- | --- | ---: | ---: | ---: |
| Bản gốc d9cae47 | local[*] | 48 | 19,346 | 30,148 |
| Tính min/max một lần, dựng trục giờ từ hai biên | local[*] | 48 | 15,233 | 26,331 |
| Cache hai bảng sạch đến khi ghi xong bảng giờ | local[*] | 48 | 18,925 | 29,578 |
| Chỉ tạo các cột PM2.5 cần dùng ngay trong bộ đọc Arrow | local[*] | 48 | 15,707 | 26,007 |
| Gom dòng theo năm/tháng trước khi ghi Parquet | local[*] | 48 | 18,701 | 29,053 |
| Chạy trên 4 lõi vật lý | local[4] | 48 | 15,928 | 26,497 |
| Thử 8 phân vùng | local[4] | 8 | 17,510 | 27,736 |
| Thử 16 phân vùng | local[4] | 16 | 14,819 | 24,385 |
| Thử 24 phân vùng | local[4] | 24 | 16,171 | 27,768 |

Đầu vào DODS/HDF5 được chọn theo thư mục tháng trước khi giải mã. Bộ đọc PM2.5 bỏ qua bước tạo hai cột thời gian gốc và tên tệp khi chạy pipeline. ERA5 cần cả năm biến gốc. Spark lọc đất liền bằng broadcast join ngay sau khi đọc. Pipeline dùng MEMORY_AND_DISK cho hai bảng sạch ở phần tính biên và ghép, rồi giải phóng cache sau khi ghi bảng giờ.

Bước gom theo tháng giảm số tệp Parquet của bảng giờ từ 96 ở bước ngay trước xuống 2. Mọi tháng vẫn tham gia cùng phép tìm đợt để giữ được chuỗi vượt ngưỡng qua ranh giới tháng. Spark bật AQE. Trên hai tháng, local[4] với 16 phân vùng có thời gian thấp nhất trong các lượt đã đo.

Để đo lại cấu hình này với thư mục đầu ra mới, chạy từ gốc dự án.

```sh
uv run python -m pm25_pipeline.cli --months 2025-01 2025-02 --spark-master 'local[4]' --shuffle-partitions 16 --clean-dir docs/data/demo-tuning
```

## Kiểm chứng toàn kỳ 36 tháng

Chạy bản mới rồi chạy lại mã gốc trên cùng dữ liệu, mặt nạ hiện tại, local[4] và 16 phân vùng. Mỗi bản chạy một lượt.

| Bản chạy | Bảng giờ (s) | Nhận diện và ghi đợt (s) | Kiểm toán (s) | Tổng (s) |
| --- | ---: | ---: | ---: | ---: |
| Mã gốc | 211,087 | 29,867 | 27,672 | 272,349 |
| Sau tối ưu | 87,071 | 20,311 | 18,520 | 129,207 |

Đối chiếu theo khóa trên toàn bộ các cột Parquet của 11.915.712 dòng giờ và 38.990 đợt cho kết quả khớp giữa hai bản (dung sai số thực 1e-12). Các thống kê đầu vào, chất lượng và đợt bụi cũng khớp. Đầu ra lịch sử trong gói dữ liệu dùng nhãn “Khác” cho 6 ô mà mặt nạ hiện tại gán “Đông Nam Bộ”, nên phép kiểm đối chiếu dùng đầu ra mã gốc chạy lại.
