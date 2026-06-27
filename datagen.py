# datagen.py
import os
import random
from datetime import datetime, timedelta

csv_filename = "heavy_sales_data.csv"

def generate_data():
    if os.path.exists(csv_filename):
        print(f"[*] File {csv_filename} đã tồn tại. Bỏ qua bước sinh dữ liệu.")
        return

    print("[*] Đang khởi tạo bộ dữ liệu lớn (200.000 dòng)...")
    products = ["Laptop", "Smartphone", "Tablet", "Monitor", "Keyboard", "Mouse", "SmartWatch", "Headphones"]
    categories = ["Electronics", "Electronics", "Electronics", "Accessories", "Accessories", "Accessories", "Electronics", "Accessories"]
    prod_cat_map = dict(zip(products, categories))
    regions = ["North", "South", "East", "West", "Central"]
    start_date = datetime(2026, 1, 1)
    
    with open(csv_filename, "w", encoding="utf-8") as f:
        # Ghi Header
        f.write("transaction_id,date,product,category,region,quantity,price\n")
        
        # Ghi 200.000 dòng dữ liệu thô
        for i in range(1, 200001):
            tx_id = f"TX{i:06d}"
            tx_date = (start_date + timedelta(days=random.randint(0, 170))).strftime("%Y-%m-%d")
            prod = random.choice(products)
            cat = prod_cat_map[prod]
            reg = random.choice(regions)
            qty = random.randint(1, 10)
            price = random.randint(10, 1500)
            f.write(f"{tx_id},{tx_date},{prod},{cat},{reg},{qty},{price}\n")
            
    print(f"[*] Sinh dữ liệu hoàn tất! Đã tạo file: {csv_filename}")

if __name__ == "__main__":
    generate_data()