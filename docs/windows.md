# Chạy dự án trên Windows

Chọn một trong hai cách theo việc bạn muốn làm.

- **[Ubuntu trên WSL2](#wsl2)** dùng cho toàn bộ quy trình từ dữ liệu thô đến bảng giờ, Spark UI và bản đồ. Đây là cách khuyến nghị để chạy bài demo.
- **[PowerShell](#powershell)** dùng để kiểm tra ZIP, xem kết quả có sẵn và thử Spark cục bộ. Phần chạy Spark trực tiếp trên Windows chưa được kiểm thử.

Các số đo trong báo cáo được thu trên Ubuntu 24.04 x86-64. Chưa có phép đo trên Windows hoặc WSL2.

## WSL2

### 1. Cài Ubuntu

Mở **PowerShell** với quyền quản trị. Nếu đã có Ubuntu, kiểm tra bằng `wsl -l -v` và bỏ qua bước cài khi cột VERSION là 2.

```powershell
wsl --list --online
wsl --install -d Ubuntu-24.04
```

Nếu danh sách dùng tên khác, thay `Ubuntu-24.04` bằng tên tương ứng. Khởi động lại khi được yêu cầu, mở Ubuntu và tạo tài khoản Linux. Kiểm tra từ PowerShell bằng `wsl -l -v`. Xem [hướng dẫn WSL của Microsoft](https://learn.microsoft.com/windows/wsl/install).

### 2. Đặt dự án trong Ubuntu

Từ đây dùng **Bash trong Ubuntu**. Chọn một cách lấy mã nguồn. Nếu đã có bản sao dự án trong Ubuntu, chuyển thẳng vào thư mục chứa `pyproject.toml`.

- Nếu đã cấu hình Git có quyền đọc kho riêng tư, chạy các lệnh dưới đây.
- Nếu tải **Code > Download ZIP**, giải nén mã nguồn trên Windows. Trong Ubuntu chạy `mkdir -p ~/bigdata-basic` rồi `cd ~/bigdata-basic` và `explorer.exe .`. Chép nội dung thư mục chứa `pyproject.toml` vào cửa sổ vừa mở. Bỏ qua lệnh Git.

```bash
sudo apt update
sudo apt install git
cd ~
owner=tieumy205
repo=bigdata-basic
base=https://github.com/$owner
git clone "$base/$repo.git"
cd bigdata-basic
```

Đặt **bigdata-basic-data.zip** từ [bản phát hành 2020-2025](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025) cạnh `pyproject.toml`. Có thể dùng `explorer.exe .` để chép tệp từ Downloads. Giữ nguyên ZIP dữ liệu.

Nếu đã clone bằng Git trên Windows và gặp lỗi `^M` khi chạy script shell, hãy dùng một bản clone mới trong Ubuntu để giữ ký tự xuống dòng LF.

### 3. Chạy thử

Làm theo [bước cài môi trường Linux và chạy thử](../README.md#linux) trong cửa sổ Ubuntu hiện tại. Cài JDK và uv bên trong Ubuntu. Không chép thư mục `.venv` từ Windows sang Linux hoặc dùng chung thư mục này giữa hai hệ điều hành.

Trong lúc Spark chạy, mở [localhost:4040](http://localhost:4040) trên trình duyệt Windows. Nếu terminal in cổng khác, thay 4040 bằng cổng đó. Khi hoàn tất, chạy `(cd docs/data/demo && explorer.exe .)` trong Bash từ thư mục gốc để xem CSV và báo cáo JSON.

### 4. Các phần tùy chọn

- [Dựng bản đồ và kiểm toán](../README.md#kiểm-toán-và-dựng-hình) bằng công cụ của Ubuntu.
- [Chạy cụm với Docker Desktop](../deploy/spark-cluster/README.md#windows) trong cùng bản Ubuntu.
- [Biên dịch báo cáo](report/outline.md#biên-dịch) bằng bộ công cụ LaTeX cài trong hệ điều hành đang dùng.

## PowerShell

Dùng một bản mã nguồn riêng ở đường dẫn ngắn, ví dụ `C:\pm25`. Mở PowerShell tại thư mục chứa `pyproject.toml`. Các lệnh dưới dùng mảng tham số để tránh ký tự nối dòng của Bash. Chạy theo thứ tự trong cùng cửa sổ.

### 1. Chuẩn bị Python

Cài [uv bằng WinGet](https://docs.astral.sh/uv/getting-started/installation/#winget) nếu chưa có.

```powershell
winget install --id=astral-sh.uv -e
```

Mở lại PowerShell tại thư mục dự án để nhận PATH mới.

```powershell
uv --version
uv sync --locked --python 3.12
$env:PYTHONUTF8 = '1'
$data = 'docs/data/replay-input'
$unpack = 'scripts/data/' +
    'unpack_data.py'
$audit = 'scripts/report/audit.py'
```

### 2. Chọn ZIP và kiểm tra trước khi giải nén

Tải tệp cần dùng từ [Assets của bản phát hành](https://github.com/tieumy205/bigdata-basic/releases/tag/data-2020-2025) vào thư mục gốc. Mỗi ZIP có một tệp SHA-256 tương ứng trong mã nguồn. Tạo hàm sau một lần để xác minh bằng [Get-FileHash](https://learn.microsoft.com/powershell/module/microsoft.powershell.utility/get-filehash).

```powershell
function Expand-Pm25Dataset {
    param([string]$Manifest)
    $ErrorActionPreference = 'Stop'
    $line = Get-Content $Manifest
    $hash, $zip = $line -split '\s+'
    $actual = Get-FileHash $zip
    if ($actual.Hash -ne $hash) {
        throw "Sai SHA-256: $zip"
    }
    $opts = @(
        $unpack
        $zip
        '--data-dir'
        $data
    )
    uv run --locked python @opts
    if ($LASTEXITCODE -ne 0) {
        throw "Lỗi giải nén: $zip"
    }
}
```

**Xem kết quả có sẵn** chỉ cần `bigdata-basic-clean.zip`. Lệnh này đọc báo cáo và ba đợt dài nhất, không khởi động Spark.

```powershell
$file = 'docs/clean-72m.sha256'
Expand-Pm25Dataset $file
$summary = @(
    $audit
    '--clean-dir'
    "$data/clean"
    '--summary-only'
    '--top-n'
    '3'
)
uv run --locked python @summary
```

Kỳ 2020-2025 có **23.831.424 dòng và 78.584 đợt**.

**Tự chạy Spark** cần `bigdata-basic-data.zip`. Giải nén đầu vào một lần.

```powershell
$file = 'docs/data-2020-2025.sha256'
Expand-Pm25Dataset $file
```

Nếu cần chạy 36 tháng, giữ nguyên ZIP 72 tháng và `$data = 'docs/data/replay-input'`.
Sau khi giải nén đầu vào, chọn 01/2023–12/2025 bằng PowerShell:

```powershell
$periods = foreach ($year in 2023..2025) {
  foreach ($month in 1..12) { '{0}-{1:D2}' -f $year, $month }
}
$run36 = @(
  '-m', 'pm25_pipeline.cli',
  '--input-root', $data,
  '--output-root', 'docs/data/reference-36m',
  '--spark-master', 'local[4]',
  '--months'
) + @($periods)
uv run --locked python @run36
```

Không cần ZIP 36 tháng riêng. Kỳ vọng 11.915.712 dòng giờ và 38.990 đợt.
Phần Spark trực tiếp trên Windows vẫn chưa được kiểm thử; có thể dùng Bash trên WSL2 theo README chính.

Nếu đã giải nén cả hai ZIP 72 tháng, có thể kiểm toán lại bằng NumPy và PyArrow.

```powershell
$ref = "$data/reference"
$check = @(
    $audit
    '--clean-dir'
    "$data/clean"
    '--mask'
    "$ref/vn_grid_mask.csv"
    '--trace-raw'
    "$data/raw"
)
uv run --locked python @check
```

### 3. Thử Spark local với JDK 21

Chạy bước này sau khi đã giải nén ZIP đầu vào. Cài [JDK 21](https://adoptium.net/temurin/releases/?version=21) cho Windows, bật tùy chọn thiết lập JAVA_HOME và PATH. Nếu phải mở lại terminal, chạy lại khối khai báo biến ở bước 1.

```powershell
java -version
$env:JAVA_HOME
$demo = 'docs/data/demo'
$job = @(
    '-m'
    'pm25_pipeline.cli'
    '--input-root'
    $data
    '--output-root'
    $demo
    '--spark-master'
    'local[4]'
    '--months'
    '2025-01'
)
uv run --locked python @job
if ($LASTEXITCODE -eq 0) {
    $result = @(
        $audit
        '--clean-dir'
        $demo
        '--summary-only'
        '--top-n'
        '3'
    )
    uv run --locked python @result
}
```

Trong lúc chạy, mở Spark UI theo địa chỉ terminal in ra. Tháng 01/2025 cho **337.032 dòng và 2.164 đợt**. Để chạy cả kỳ, bỏ cả hai dòng `'--months'` và `'2025-01'`, đổi `$demo` sang thư mục mới rồi tạo lại `$job`. Chạy lại cùng thư mục sẽ ghi đè các bảng cũ.

### Xử lý sự cố

- **Không nhận lệnh java hoặc uv**. Kiểm tra `Get-Command java` và `Get-Command uv`. JAVA_HOME phải trỏ tới thư mục JDK, không kèm `bin`.
- **SHA-256 không khớp**. Hai kỳ phát hành dùng cùng tên ZIP đầu vào. Kiểm tra lại kỳ, tên tệp và tải lại nếu cần.
- **Dataset path already exists**. Bỏ qua phần đã giải nén hoặc chọn thư mục đích mới. Không xóa bộ dữ liệu đang dùng.
- **Lỗi Hadoop khi ghi Parquet, winutils.exe hoặc NativeIO**. Chuyển sang [WSL2](#wsl2) và chạy từ thư mục trong Ubuntu. Không cần tải tệp thực thi Hadoop từ nguồn không rõ xuất xứ.
- **Spark UI không mở**. Kiểm tra tiến trình còn chạy và đúng cổng. Giao diện local đóng khi phiên Spark dừng.
