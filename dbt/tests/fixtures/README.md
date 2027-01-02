# CI Test Fixtures

Dữ liệu mẫu tổng hợp (synthetic, không chứa CSV Kaggle) dùng cho GitHub Actions CI chạy đầy đủ `dbt build --target ci` được đặt tại:

- `sql/ci/seed_raw_ci.sql`

File SQL được đặt ngoài thư mục `dbt/tests/` vì `dbt_project.yml` cấu hình `test-paths: ["tests"]` — mọi file `.sql` bên dưới `dbt/tests/` đều sẽ được dbt parse thành singular data test.
