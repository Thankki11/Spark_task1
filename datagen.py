"""
datagen.py — Sinh dữ liệu lớn cho Spark Lab
Target: ~6GB, 70,000,000 dòng
Kịch bản: Spill, Shuffle, Skew, Broadcast Join, OOM pressure
"""
import os
import random
from datetime import datetime, timedelta
import time

# ═══════════════════════════════════════════
# CẤU HÌNH — Chỉnh NUM_ROWS để thay đổi size
# ═══════════════════════════════════════════
NUM_ROWS        = 70_000_000   # ~6GB
MAIN_FILE       = "heavy_sales_data.csv"
PRODUCT_FILE    = "products_dim.csv"
CUSTOMER_FILE   = "customers_dim.csv"

PRODUCTS = [
    ("Laptop",      "Electronics",  800,  2000, 2),
    ("Smartphone",  "Electronics",  300,  1500, 15),
    ("Tablet",      "Electronics",  200,  800,  3),
    ("Monitor",     "Electronics",  150,  600,  2),
    ("SmartWatch",  "Electronics",  100,  500,  4),
    ("Headphones",  "Electronics",  50,   400,  3),
    ("Keyboard",    "Accessories",  20,   200,  5),
    ("Mouse",       "Accessories",  10,   150,  6),
    ("USB Hub",     "Accessories",  15,   80,   4),
    ("Webcam",      "Accessories",  30,   250,  3),
    ("Desk",        "Furniture",    100,  800,  1),
    ("Chair",       "Furniture",    80,   600,  1),
    ("Shelf",       "Furniture",    40,   200,  1),
    ("Lamp",        "Furniture",    20,   100,  2),
    ("Shirt",       "Clothing",     15,   80,   4),
    ("Shoes",       "Clothing",     30,   200,  3),
    ("Jacket",      "Clothing",     50,   300,  2),
    ("Pants",       "Clothing",     20,   120,  3),
    ("Book",        "Education",    10,   60,   5),
    ("Course",      "Education",    50,   500,  2),
]

REGIONS = [
    ("East",    40),
    ("West",    20),
    ("North",   15),
    ("South",   15),
    ("Central", 10),
]

CUSTOMER_TIERS  = ["Bronze", "Silver", "Gold", "Platinum"]
NUM_CUSTOMERS   = 50_000

def weighted_choice(items):
    population = []
    for item, weight in items:
        population.extend([item] * weight)
    return random.choice(population)

def generate_products_dim():
    if os.path.exists(PRODUCT_FILE):
        print(f"  [skip] {PRODUCT_FILE} đã tồn tại")
        return
    with open(PRODUCT_FILE, "w", encoding="utf-8") as f:
        f.write("product,category,brand,warranty_years,weight_kg,is_premium\n")
        brands = {
            "Electronics": ["Apple","Samsung","Sony","LG","Dell"],
            "Accessories": ["Logitech","Razer","Anker","Belkin","TP-Link"],
            "Furniture":   ["IKEA","Herman Miller","Steelcase","FlexiSpot","Autonomous"],
            "Clothing":    ["Nike","Adidas","Uniqlo","H&M","Zara"],
            "Education":   ["Pearson","O Reilly","Udemy","Coursera","edX"],
        }
        for name, category, price_min, price_max, _ in PRODUCTS:
            brand      = random.choice(brands.get(category, ["Generic"]))
            warranty   = random.randint(1, 3)
            weight     = round(random.uniform(0.1, 5.0), 2)
            is_premium = 1 if price_max > 500 else 0
            f.write(f"{name},{category},{brand},{warranty},{weight},{is_premium}\n")
    print(f"  [ok] {PRODUCT_FILE}: {len(PRODUCTS)} sản phẩm")

def generate_customers_dim():
    if os.path.exists(CUSTOMER_FILE):
        print(f"  [skip] {CUSTOMER_FILE} đã tồn tại")
        return
    with open(CUSTOMER_FILE, "w", encoding="utf-8") as f:
        f.write("customer_id,customer_tier,city,age_group,is_member\n")
        cities = ["Hanoi","HCMC","Danang","Hue","Cantho",
                  "Haiphong","NhaTrang","Vungtau","QuangNinh","BinhDuong"]
        age_groups = ["18-25","26-35","36-45","46-55","55+"]
        for i in range(1, NUM_CUSTOMERS + 1):
            tier   = random.choice(CUSTOMER_TIERS)
            city   = random.choice(cities)
            age    = random.choice(age_groups)
            is_mem = random.randint(0, 1)
            f.write(f"C{i:06d},{tier},{city},{age},{is_mem}\n")
    print(f"  [ok] {CUSTOMER_FILE}: {NUM_CUSTOMERS:,} khách hàng")

def generate_main_data():
    if os.path.exists(MAIN_FILE):
        size_gb = os.path.getsize(MAIN_FILE) / 1024 / 1024 / 1024
        print(f"  [skip] {MAIN_FILE} đã tồn tại ({size_gb:.2f} GB)")
        return

    print(f"  Đang sinh {NUM_ROWS:,} dòng → target ~6GB...")
    print(f"  Ước tính thời gian: 15-25 phút tùy máy")

    start_date = datetime(2022, 1, 1)
    end_date   = datetime(2026, 6, 1)
    date_range = (end_date - start_date).days

    product_weights = [(p[0], p[4]) for p in PRODUCTS]
    product_prices  = {p[0]: (p[2], p[3]) for p in PRODUCTS}
    product_cats    = {p[0]: p[1] for p in PRODUCTS}

    BATCH = 100_000
    t0    = time.time()

    with open(MAIN_FILE, "w", encoding="utf-8", buffering=16 * 1024 * 1024) as f:
        f.write("transaction_id,date,product,category,region,"
                "quantity,unit_price,discount_pct,customer_id,"
                "payment_method,is_returned\n")

        for i in range(1, NUM_ROWS + 1):
            tx_id      = f"TX{i:09d}"
            tx_date    = (start_date + timedelta(days=random.randint(0, date_range))).strftime("%Y-%m-%d")
            product    = weighted_choice(product_weights)
            category   = product_cats[product]
            region     = weighted_choice(REGIONS)
            pmin, pmax = product_prices[product]
            unit_price = random.randint(pmin, pmax)
            quantity   = random.randint(1, 20)
            month      = random.randint(1, 12)
            discount   = random.choice([0,0,0,5,10,15,20]) if month >= 10 else \
                         random.choice([0,0,0,0,5,10])
            customer_id = f"C{random.randint(1, NUM_CUSTOMERS):06d}"
            payment    = random.choice(["CreditCard","CreditCard","Cash",
                                        "BankTransfer","EWallet","EWallet"])
            is_returned = 1 if random.random() < 0.03 else 0

            f.write(f"{tx_id},{tx_date},{product},{category},{region},"
                    f"{quantity},{unit_price},{discount},{customer_id},"
                    f"{payment},{is_returned}\n")

            if i % (BATCH * 5) == 0:
                elapsed = time.time() - t0
                pct     = i / NUM_ROWS * 100
                size_gb = os.path.getsize(MAIN_FILE) / 1024 / 1024 / 1024
                speed   = i / elapsed / 1000
                eta     = (NUM_ROWS - i) / (i / elapsed)
                print(f"    {pct:5.1f}%  {i:>12,} dòng  "
                      f"{size_gb:>6.2f} GB  "
                      f"{speed:.0f}K rows/s  "
                      f"ETA {eta/60:.1f} phút")

    size_gb = os.path.getsize(MAIN_FILE) / 1024 / 1024 / 1024
    elapsed = time.time() - t0
    print(f"\n  [ok] {MAIN_FILE}: {NUM_ROWS:,} dòng, {size_gb:.2f} GB ({elapsed/60:.1f} phút)")

def print_summary():
    print("\n" + "="*60)
    print("  FILES ĐƯỢC TẠO RA")
    print("="*60)
    files = [MAIN_FILE, PRODUCT_FILE, CUSTOMER_FILE]
    total = 0
    for fname in files:
        if os.path.exists(fname):
            mb   = os.path.getsize(fname) / 1024 / 1024
            rows = sum(1 for _ in open(fname, encoding="utf-8")) - 1
            total += mb
            print(f"  {fname:<28} {mb/1024:>6.2f} GB  {rows:>14,} dòng")
    print(f"  {'TỔNG':<28} {total/1024:>6.2f} GB")
    print("="*60)
    print("""
  CÁC KỊCH BẢN CÓ THỂ TEST VỚI ~6GB:

  1. SPILL TO DISK (rõ ràng hơn nhiều)
     executor-memory 512m → Spill chắc chắn xảy ra!
     Xem: Stages → cột Spill (Memory) và Spill (Disk)

  2. DATA SKEW (thấy rõ hơn)
     groupBy region → "East" chiếm ~40% = ~2.4GB
     1 task phải xử lý 2.4GB trong khi các task khác ~600MB

  3. BROADCAST JOIN
     heavy_sales_data (6GB) JOIN products_dim (1KB)
     → Broadcast rõ ràng hơn, tiết kiệm nhiều hơn

  4. SHUFFLE PARTITIONS
     200 partitions trên 6GB = mỗi partition ~30MB (hợp lý hơn)
     vs 40 partitions = mỗi partition ~150MB

  5. CACHE (thấy rõ hiệu quả)
     Không cache: đọc 6GB × 3 lần = 18GB I/O
     Có cache: đọc 6GB × 1 lần + đọc cache × 2 lần
""")

if __name__ == "__main__":
    print("="*60)
    print("  DATAGEN — Spark Lab Dataset Generator")
    print(f"  Target: {NUM_ROWS:,} dòng (~6GB)")
    print("="*60 + "\n")

    print("[1/3] Sinh bảng Products dimension...")
    generate_products_dim()

    print("[2/3] Sinh bảng Customers dimension...")
    generate_customers_dim()

    print("[3/3] Sinh file chính (~6GB, mất 15-25 phút)...")
    generate_main_data()

    print_summary()