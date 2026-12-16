# Mục lục và minh chứng cho báo cáo PM2.5 Việt Nam

Mục lục bám cấu trúc tại mục 6.1 của [yêu cầu đồ án](<../Yêu cầu đồ án.md>). Toàn bộ các chương 1--9, Tài liệu tham khảo (APA 7) và Phụ lục đã được hoàn thiện dựa trên hệ thống `src/pm25_pipeline/` và kết quả toàn kỳ 72 tháng (01/2020–12/2025). Các thí nghiệm hiệu năng và bộ nhớ từ đợt 2023–2025 được ghi rõ phạm vi.

| Phần | Nội dung | Hình, bảng và minh chứng đã đưa vào PDF |
| --- | --- | --- |
| Bìa và thông tin sinh viên | Đề tài, học phần, lớp, giảng viên hướng dẫn, MSSV và họ tên | Khung bìa đôi theo mẫu SGU (`pages/bia.tex`). |
| Tóm tắt | Tối đa 250 từ, gồm bài toán, pipeline, công nghệ, dữ liệu và kết quả | Số liệu toàn kỳ và minh chứng cụm Spark Standalone (`pages/tom_tat.tex`). |
| 1. Giới thiệu | Bối cảnh, mục tiêu, câu hỏi kỹ thuật, ranh giới `Storage → Processing` | Phân định ranh giới `src/` và `scripts/`. |
| 2. Cơ sở và công nghệ liên quan | PM2.5, QCVN/WHO, công thức vật lý (Magnus RH, gió, BLH), Spark + Arrow | Các phương trình vật lý và 4 cơ chế cốt lõi của Spark. |
| 3. Dữ liệu và yêu cầu | Nguồn GEOS-CF `.dods` + ERA5 `.h5` + geoBoundaries, cắt lưới 2 tầng | Bảng nguồn, hợp đồng dữ liệu và mẫu đã giải mã từ tệp thô, kèm đầu ra. |
| 4. Thiết kế hệ thống | Kiến trúc phân tách ranh giới, đồng bộ UTC, Broadcast Join, Spark Window | **Hình 4.1 (TikZ)** sơ đồ kiến trúc & Bảng lập luận công nghệ. |
| 5. Cài đặt và triển khai | Môi trường, tổ chức mô-đun, lệnh chạy tái lập và sự cố trong lõi | Bảng phiên bản phần mềm, khối lệnh tái lập. |
| 6. Thực nghiệm và đánh giá | Kiểm thử tính tay (`pytest`), kiểm toán Tầng 2, độ nhạy, đối chiếu Pandas–Spark qua MinIO và thử nghiệm cụm Standalone trên một máy | Bảng kiểm toán, P95 theo năm, bảng và hình hiệu năng, bảng độ nhạy, sơ đồ cụm và minh chứng từ History Server. |
| 7. Kết quả demo | Nhật ký chạy 72 tháng, truy vết 6 giờ Hà Nội 12/01/2025, 6 vùng & khí tượng | Log 72 tháng, bản đồ PM2.5 và số đợt, truy vết, số ngày có đợt và nhóm ô liền kề. |
| 8. Thảo luận | Bài học kỹ thuật, thử nghiệm mở rộng theo địa danh biển đảo tháng 12/2025 và giới hạn diễn giải | Phân tích khách quan và hướng cải tiến. |
| 9. Kết luận | Tổng hợp kết quả định lượng và khả năng tích hợp hạ nguồn | Kết nối với `Processing → Analytics` và `Presentation`. |
| Tài liệu tham khảo | 14 nguồn chính thức và học thuật trích dẫn đúng chuẩn BibLaTeX APA 7 | `references.bib` với cấu hình ngắt URL tối ưu. |
| Phụ lục | Cấu trúc kho mã nguồn, hướng dẫn tái lập, phân công đóng góp và các phép đo hiệu năng bổ sung | Bảng B.1 và các phép đo bổ sung. |

## Biên dịch

Dùng XeLaTeX, Biber và latexmk trong cùng môi trường. Kiểm tra phông Times New Roman theo `config/fonts.tex`.

- **Linux và Ubuntu trên WSL2**. Cài TeX Live có hỗ trợ XeLaTeX, tiếng Việt, BibLaTeX APA và Biber. Kiểm tra tên phông thực tế bằng `fc-match "Times New Roman"` và `fc-match "TeX Gyre Heros"`. Nếu kết quả là phông thay thế, cài phông tương ứng trong Ubuntu.
- **Windows**. Dùng TeX Live cho Windows có các thành phần trên, mở PowerShell tại thư mục dự án và kiểm tra bằng `Get-Command xelatex,biber,latexmk`. Có thể biên dịch trong [WSL2](../windows.md#wsl2) nếu đã chuẩn bị bộ phông và TeX Live trong Ubuntu.

Từ gốc dự án, chạy `cd docs/report`. Lệnh sau dùng được trong Bash và PowerShell. Kết quả nằm ở `build/main.pdf`.

```sh
latexmk -xelatex -synctex=1 -file-line-error -halt-on-error -outdir=build main.tex
```

MSSV khi biên dịch được đọc từ `config/student.local.tex` nếu tệp có mặt. Tạo tệp này với dòng `\renewcommand{\StudentId}{MSSV-của-bạn}` để điền MSSV vào bìa.
