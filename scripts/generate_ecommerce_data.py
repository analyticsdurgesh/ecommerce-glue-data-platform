#!/usr/bin/env python3
"""
generate_ecommerce_data.py
==========================

Synthetic, production-style e-commerce data lake source for an AWS Glue /
PySpark / S3 / Athena ETL project (Bronze -> Silver -> Gold).

Generates five linked datasets as CSV, laid out the way a real raw zone looks:

    <out>/raw/<entity>/ingestion_date=YYYY-MM-DD/<entity>_YYYYMMDD_part-NNN.csv

    orders     one row per order *version* (PLACED -> SHIPPED -> DELIVERED -> RETURNED,
               or PLACED -> CANCELLED)
    payments   one row per payment *version* (PENDING -> SUCCESS/FAILED -> REFUNDED)
    customers  SCD-style versions (city / phone changes, status changes)
    products   versions for price changes, OUT_OF_STOCK, DISCONTINUED
    sellers    versions for rating changes and sellers going INACTIVE

Also writes, outside raw/ (do NOT give these to students up front):

    <out>/_meta/generation_summary.json   counts, distributions, validation checks
    <out>/_meta/dq_ground_truth.csv       every injected issue, row by row (answer key)

Design notes
------------
* Everything is vectorised with numpy/pandas. The only Python loops are over
  small reference lists (categories, sub-categories, issue types, output files).
* Referential integrity holds on clean rows: an order never predates its
  customer's registration or its product's launch, the price on the order is the
  product's price *at order time* (point-in-time), sellers that go inactive stop
  receiving orders, and statuses that end a lifecycle (customer INACTIVE,
  product DISCONTINUED) only happen after the entity's last order.
* Data-quality problems are injected afterwards into disjoint row sets, at
  configurable rates, and logged to the ground-truth file.

Usage
-----
    pip install numpy pandas faker          # faker is optional
    python generate_ecommerce_data.py                       # full size (~500k orders)
    python generate_ecommerce_data.py --scale 0.05          # quick 5% test run
    python generate_ecommerce_data.py --orders 2000000      # bigger run
    python generate_ecommerce_data.py --no-dq               # clean data only
    python generate_ecommerce_data.py --help
"""
from __future__ import annotations

import argparse
import json
import math
import shutil
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

try:  # Faker is optional: it only feeds the name pools.
    from faker import Faker
except ImportError:  # pragma: no cover
    Faker = None

# --------------------------------------------------------------------------- #
# Time helpers (everything internal is int64 nanoseconds since epoch)
# --------------------------------------------------------------------------- #
SEC = 1_000_000_000
MIN = 60 * SEC
HOUR = 60 * MIN
DAY = 24 * HOUR
NAT = np.iinfo(np.int64).min  # pandas reads this sentinel as NaT


def to_ns(s: str) -> int:
    return pd.Timestamp(s).value


def fmt_ts(ns: np.ndarray, fmt: str = "%Y-%m-%d %H:%M:%S") -> np.ndarray:
    out = pd.DatetimeIndex(pd.to_datetime(np.asarray(ns, dtype=np.int64))).strftime(fmt)
    return np.asarray(out, dtype=object)


def fmt_date(ns: np.ndarray) -> np.ndarray:
    return fmt_ts(ns, "%Y-%m-%d")


def uniform_ns(rng, lo, hi, n=None):
    """Uniform int64 timestamps in [lo, hi). lo/hi may be scalars or arrays."""
    lo = np.asarray(lo, dtype=np.int64)
    hi = np.asarray(hi, dtype=np.int64)
    size = n if n is not None else np.broadcast(lo, hi).shape
    span = np.maximum(hi - lo, 1).astype(np.float64)
    return lo + (rng.random(size) * span).astype(np.int64)


def make_ids(prefix: str, nums, width: int) -> np.ndarray:
    s = pd.Series(np.asarray(nums), dtype="int64").astype(str).str.zfill(width)
    return (prefix + s).to_numpy(dtype=object)


def digits(rng, n, k) -> np.ndarray:
    """n random k-digit numeric strings (leading zeros allowed)."""
    return pd.Series(rng.integers(0, 10**k, n), dtype="int64").astype(str).str.zfill(k).to_numpy(dtype=object)


def round_price(x: np.ndarray) -> np.ndarray:
    """Indian retail price points: 1,299 / 499 / 89."""
    x = np.asarray(x, dtype=np.float64)
    out = np.where(x >= 1000, np.round(x / 100) * 100 - 1,
          np.where(x >= 100, np.round(x / 10) * 10 - 1, np.round(x)))
    return np.maximum(out, 9).astype(np.float64)


def weighted_prefix_choice(rng, sorted_times, weights, query_times):
    """For each query time t pick an index i with sorted_times[i] <= t, with
    probability proportional to weights[i]. Fully vectorised via cumulative
    weights + searchsorted. Guarantees e.g. no order before a customer exists."""
    cw = np.cumsum(np.asarray(weights, dtype=np.float64))
    k = np.searchsorted(sorted_times, query_times, side="right")
    if (k == 0).any():
        raise ValueError("query time earlier than every candidate")
    target = rng.random(len(query_times)) * cw[k - 1]
    idx = np.searchsorted(cw, target, side="right")
    return np.minimum(idx, k - 1)


# --------------------------------------------------------------------------- #
# Reference data
# --------------------------------------------------------------------------- #
# (city, state, weight, metro)
CITIES = [
    ("Bengaluru", "Karnataka", 9.0, True), ("Mysuru", "Karnataka", 1.0, False),
    ("Mangaluru", "Karnataka", 0.7, False), ("Hubballi", "Karnataka", 0.6, False),
    ("Mumbai", "Maharashtra", 9.5, True), ("Pune", "Maharashtra", 5.0, True),
    ("Thane", "Maharashtra", 2.0, True), ("Nagpur", "Maharashtra", 1.5, False),
    ("Nashik", "Maharashtra", 1.0, False), ("New Delhi", "Delhi", 9.0, True),
    ("Chennai", "Tamil Nadu", 6.0, True), ("Coimbatore", "Tamil Nadu", 1.4, False),
    ("Madurai", "Tamil Nadu", 0.9, False), ("Hyderabad", "Telangana", 7.0, True),
    ("Warangal", "Telangana", 0.5, False), ("Kolkata", "West Bengal", 5.5, True),
    ("Howrah", "West Bengal", 0.9, False), ("Siliguri", "West Bengal", 0.5, False),
    ("Ahmedabad", "Gujarat", 4.0, True), ("Surat", "Gujarat", 2.2, False),
    ("Vadodara", "Gujarat", 1.2, False), ("Rajkot", "Gujarat", 0.8, False),
    ("Lucknow", "Uttar Pradesh", 2.2, False), ("Kanpur", "Uttar Pradesh", 1.2, False),
    ("Noida", "Uttar Pradesh", 2.5, True), ("Ghaziabad", "Uttar Pradesh", 1.5, True),
    ("Varanasi", "Uttar Pradesh", 0.7, False), ("Agra", "Uttar Pradesh", 0.6, False),
    ("Gurugram", "Haryana", 3.0, True), ("Faridabad", "Haryana", 1.2, True),
    ("Jaipur", "Rajasthan", 2.4, False), ("Jodhpur", "Rajasthan", 0.6, False),
    ("Udaipur", "Rajasthan", 0.5, False), ("Kochi", "Kerala", 1.5, False),
    ("Thiruvananthapuram", "Kerala", 1.0, False), ("Kozhikode", "Kerala", 0.6, False),
    ("Indore", "Madhya Pradesh", 1.5, False), ("Bhopal", "Madhya Pradesh", 1.1, False),
    ("Ludhiana", "Punjab", 1.0, False), ("Amritsar", "Punjab", 0.6, False),
    ("Mohali", "Punjab", 0.5, False), ("Patna", "Bihar", 1.1, False),
    ("Bhubaneswar", "Odisha", 0.9, False), ("Visakhapatnam", "Andhra Pradesh", 1.1, False),
    ("Vijayawada", "Andhra Pradesh", 0.8, False), ("Guwahati", "Assam", 0.9, False),
    ("Chandigarh", "Chandigarh", 1.0, False), ("Dehradun", "Uttarakhand", 0.6, False),
]
CITY_NAME = np.array([c[0] for c in CITIES], dtype=object)
CITY_STATE = np.array([c[1] for c in CITIES], dtype=object)
CITY_W = np.array([c[2] for c in CITIES]) / sum(c[2] for c in CITIES)
CITY_METRO = np.array([c[3] for c in CITIES])

STATE_ABBR = {
    "Karnataka": "KA", "Maharashtra": "MH", "Delhi": "DL", "Tamil Nadu": "TN",
    "Telangana": "TS", "West Bengal": "WB", "Gujarat": "GJ", "Uttar Pradesh": "UP",
    "Haryana": "HR", "Rajasthan": "RJ", "Kerala": "KL", "Madhya Pradesh": "MP",
    "Punjab": "PB", "Bihar": "BR", "Odisha": "OD", "Andhra Pradesh": "AP",
    "Assam": "AS", "Chandigarh": "CH", "Uttarakhand": "UK",
}
CITY_ALIASES = {
    "Bengaluru": ["Bangalore", "BLR", "Bengaluru Urban"], "Mumbai": ["Bombay", "Mumbai City"],
    "Gurugram": ["Gurgaon"], "New Delhi": ["Delhi", "NewDelhi", "N. Delhi"],
    "Chennai": ["Madras"], "Kolkata": ["Calcutta"], "Mysuru": ["Mysore"],
    "Mangaluru": ["Mangalore"], "Thiruvananthapuram": ["Trivandrum"],
    "Kochi": ["Cochin", "Ernakulam"], "Vadodara": ["Baroda"], "Puducherry": ["Pondicherry"],
    "Visakhapatnam": ["Vizag"], "Hubballi": ["Hubli"], "Kozhikode": ["Calicut"],
    "Varanasi": ["Banaras"], "Noida": ["Gautam Buddh Nagar"],
}

# category -> product/seller weights, GST %, return rate, sub-categories
# sub-category -> (brands, (min price, max price), product nouns)
CATALOG = {
    "Electronics": dict(pw=0.18, sw=0.16, gst=18, ret=0.05, subs={
        "Smartphones": (["Samsung", "Apple", "Xiaomi", "OnePlus", "Realme", "Vivo", "Oppo", "Motorola"], (6999, 149999), ["5G Smartphone", "Smartphone"]),
        "Laptops": (["HP", "Dell", "Lenovo", "Asus", "Acer", "Apple", "MSI"], (24999, 249999), ["Laptop", "Thin & Light Laptop", "Gaming Laptop"]),
        "Headphones": (["boAt", "Sony", "JBL", "Noise", "Sennheiser", "OnePlus"], (499, 34999), ["Wireless Earbuds", "Over-Ear Headphones", "Neckband"]),
        "Smartwatches": (["Noise", "boAt", "Fire-Boltt", "Samsung", "Apple", "Amazfit"], (1299, 89999), ["Smartwatch", "Fitness Band"]),
        "Televisions": (["Samsung", "LG", "Sony", "Xiaomi", "TCL", "OnePlus"], (10999, 199999), ["4K Smart TV", "LED Smart TV", "QLED TV"]),
        "Cameras": (["Canon", "Nikon", "Sony", "Fujifilm", "GoPro"], (9999, 249999), ["Mirrorless Camera", "DSLR Camera", "Action Camera"]),
        "Accessories": (["Ambrane", "Portronics", "Anker", "Belkin", "boAt", "Mi"], (199, 4999), ["Power Bank", "Fast Charger", "USB-C Cable", "Phone Case"]),
    }),
    "Fashion": dict(pw=0.24, sw=0.24, gst=12, ret=0.14, subs={
        "Men's Clothing": (["Levi's", "Allen Solly", "Peter England", "Roadster", "H&M", "U.S. Polo Assn."], (399, 4999), ["Slim Fit Shirt", "Crew Neck T-Shirt", "Regular Fit Jeans", "Chinos"]),
        "Women's Clothing": (["Biba", "W", "Libas", "Zara", "Fabindia", "H&M"], (449, 6999), ["Kurta Set", "A-Line Dress", "Printed Top", "Palazzo"]),
        "Footwear": (["Nike", "Adidas", "Puma", "Bata", "Skechers", "Woodland", "Campus"], (499, 12999), ["Running Shoes", "Sneakers", "Sandals", "Formal Shoes"]),
        "Watches": (["Titan", "Fastrack", "Casio", "Fossil", "Timex"], (799, 24999), ["Analog Watch", "Chronograph Watch", "Digital Watch"]),
        "Bags": (["Wildcraft", "American Tourister", "Skybags", "Safari", "Lavie"], (499, 8999), ["Backpack", "Trolley Bag", "Handbag", "Laptop Bag"]),
    }),
    "Home & Kitchen": dict(pw=0.13, sw=0.13, gst=18, ret=0.05, subs={
        "Cookware": (["Prestige", "Hawkins", "Pigeon", "Wonderchef"], (299, 6999), ["Pressure Cooker", "Non-Stick Kadai", "Cookware Set", "Tawa"]),
        "Small Appliances": (["Philips", "Bajaj", "Havells", "Morphy Richards", "Butterfly"], (799, 14999), ["Mixer Grinder", "Air Fryer", "Electric Kettle", "Induction Cooktop"]),
        "Furniture": (["Nilkamal", "Wakefit", "Sleepwell", "Durian"], (1999, 49999), ["Office Chair", "Study Table", "Mattress", "Bookshelf"]),
        "Home Decor": (["Home Centre", "Urban Ladder", "Solimo"], (199, 5999), ["Wall Clock", "Table Lamp", "Photo Frame Set", "Cushion Covers"]),
        "Bedding": (["Bombay Dyeing", "Spaces", "Wakefit", "Solimo"], (399, 5999), ["Double Bedsheet", "Comforter", "Pillow Pair"]),
    }),
    "Large Appliances": dict(pw=0.04, sw=0.05, gst=28, ret=0.03, subs={
        "Refrigerators": (["LG", "Samsung", "Whirlpool", "Godrej", "Haier"], (13999, 129999), ["Double Door Refrigerator", "Single Door Refrigerator"]),
        "Washing Machines": (["LG", "Samsung", "IFB", "Bosch", "Whirlpool"], (11999, 69999), ["Front Load Washing Machine", "Top Load Washing Machine"]),
        "Air Conditioners": (["Voltas", "Daikin", "LG", "Blue Star", "Lloyd"], (26999, 79999), ["1.5 Ton Split AC", "1 Ton Split AC", "Window AC"]),
    }),
    "Beauty & Personal Care": dict(pw=0.11, sw=0.10, gst=18, ret=0.03, subs={
        "Skincare": (["Lakme", "Nivea", "Mamaearth", "Minimalist", "The Derma Co", "Plum"], (149, 1999), ["Face Serum", "Moisturiser", "Sunscreen SPF 50", "Face Wash"]),
        "Haircare": (["L'Oreal", "Dove", "Pantene", "Head & Shoulders", "Mamaearth"], (149, 1499), ["Shampoo", "Conditioner", "Hair Oil", "Hair Mask"]),
        "Makeup": (["Lakme", "Maybelline", "Sugar", "Nykaa", "MAC"], (199, 3499), ["Matte Lipstick", "Kajal", "Foundation", "Compact"]),
        "Fragrances": (["Fogg", "Bella Vita", "Wild Stone", "Engage", "Davidoff"], (199, 6999), ["Eau de Parfum", "Body Spray", "Deodorant"]),
        "Grooming": (["Philips", "Gillette", "Beardo", "Bombay Shaving Company"], (199, 4999), ["Beard Trimmer", "Razor Kit", "Beard Oil"]),
    }),
    "Grocery": dict(pw=0.12, sw=0.14, gst=5, ret=0.01, subs={
        "Staples": (["Aashirvaad", "Fortune", "Tata Sampann", "India Gate", "Daawat"], (59, 1299), ["Atta", "Basmati Rice", "Toor Dal", "Sunflower Oil"]),
        "Snacks": (["Haldiram's", "Lay's", "Bingo", "Britannia", "Parle"], (10, 499), ["Namkeen", "Potato Chips", "Cookies", "Bhujia"]),
        "Beverages": (["Tata Tea", "Nescafe", "Bru", "Red Label", "Tropicana"], (49, 999), ["Tea", "Instant Coffee", "Fruit Juice"]),
        "Dairy & Breakfast": (["Amul", "Kellogg's", "Saffola", "Quaker"], (39, 799), ["Ghee", "Corn Flakes", "Oats", "Butter"]),
    }),
    "Books": dict(pw=0.07, sw=0.06, gst=0, ret=0.02, subs={
        "Fiction": (["Penguin Random House", "HarperCollins", "Rupa", "Pan Macmillan"], (149, 899), ["Novel"]),
        "Non-Fiction": (["Penguin Random House", "HarperCollins", "Bloomsbury", "Westland"], (199, 1299), ["Book"]),
        "Academic": (["Arihant", "S. Chand", "McGraw Hill", "Pearson"], (199, 1999), ["Guide"]),
        "Children": (["Scholastic", "Penguin Random House", "Pratham"], (99, 699), ["Story Book"]),
    }),
    "Sports & Fitness": dict(pw=0.06, sw=0.07, gst=12, ret=0.05, subs={
        "Fitness Equipment": (["Domyos", "Boldfit", "Cockatoo", "PowerMax"], (299, 39999), ["Dumbbell Set", "Treadmill", "Resistance Bands", "Exercise Bike"]),
        "Cricket": (["SG", "SS", "Kookaburra", "MRF"], (299, 14999), ["English Willow Bat", "Kashmir Willow Bat", "Cricket Kit", "Leather Ball"]),
        "Cycling": (["Hero", "Firefox", "Btwin", "Hercules"], (4999, 39999), ["Mountain Bike", "City Bike", "Kids Cycle"]),
        "Yoga": (["Boldfit", "Strauss", "Kimjaly"], (199, 2999), ["Yoga Mat", "Yoga Block", "Foam Roller"]),
    }),
    "Toys & Baby": dict(pw=0.05, sw=0.05, gst=12, ret=0.04, subs={
        "Toys": (["Funskool", "Hot Wheels", "LEGO", "Mattel", "Hasbro"], (199, 9999), ["Building Set", "Board Game", "Die-Cast Car", "Soft Toy"]),
        "Baby Care": (["Pampers", "Huggies", "Johnson's", "Himalaya", "MamyPoko"], (149, 2499), ["Diaper Pants", "Baby Wipes", "Baby Lotion", "Baby Shampoo"]),
    }),
}
CAT_NAMES = list(CATALOG)
CAT_PW = np.array([CATALOG[c]["pw"] for c in CAT_NAMES]); CAT_PW /= CAT_PW.sum()
CAT_SW = np.array([CATALOG[c]["sw"] for c in CAT_NAMES]); CAT_SW /= CAT_SW.sum()

VARIANTS = {
    "Electronics": ["(Black)", "(Blue)", "(Silver)", "(128GB)", "(256GB)", "(8GB RAM)", "(White)", ""],
    "Fashion": ["(Navy)", "(Black)", "(Olive)", "(Size M)", "(Size L)", "(Pack of 2)", "(Maroon)", ""],
    "Home & Kitchen": ["(3 L)", "(5 L)", "(Grey)", "(Set of 3)", "(Queen)", "(King)", ""],
    "Large Appliances": ["(5 Star)", "(3 Star)", "(Inverter)", "(7 kg)", "(8 kg)", "(260 L)", ""],
    "Beauty & Personal Care": ["(50 ml)", "(100 ml)", "(200 ml)", "(Pack of 2)", ""],
    "Grocery": ["(1 kg)", "(5 kg)", "(500 g)", "(1 L)", "(Pack of 4)", "(200 g)"],
    "Books": ["(Paperback)", "(Hardcover)", "(Paperback)"],
    "Sports & Fitness": ["(Full Size)", "(Size 5)", "(10 kg)", "(26 inch)", ""],
    "Toys & Baby": ["(Pack of 40)", "(Medium)", "(Large)", "(3+ Years)", ""],
}
BOOK_WORDS_A = ["The Silent", "A Thousand", "Midnight", "The Last", "Beyond the", "Monsoon", "The Hidden",
                "Notes on", "The Art of", "Letters from", "Rivers of", "The Quiet", "Atomic", "Deep"]
BOOK_WORDS_B = ["River", "Kingdom", "Mountains", "Habits", "City", "Garden", "Empire", "Monsoon",
                "Work", "Stars", "Station", "Inheritance", "Mind", "Journey"]

SELLER_WORDS = {
    "Electronics": ["Electronics", "Digital World", "Mobile Hub", "Tech Mart", "Gadgets"],
    "Fashion": ["Fashions", "Garments", "Apparel Co", "Trends", "Clothing Co"],
    "Home & Kitchen": ["Home Store", "Kitchenware", "Home Needs", "Decor House"],
    "Large Appliances": ["Appliances", "Electricals", "Home Appliances"],
    "Beauty & Personal Care": ["Beauty Store", "Cosmetics", "Wellness", "Care Products"],
    "Grocery": ["Kirana", "Provisions", "Fresh Mart", "Supermart", "Foods"],
    "Books": ["Book House", "Book Depot", "Booksellers", "Book Centre"],
    "Sports & Fitness": ["Sports", "Fitness Hub", "Sports Gallery"],
    "Toys & Baby": ["Toy World", "Kids Store", "Baby Care", "Toys & Gifts"],
}
SELLER_SUFFIX = ["Pvt Ltd", "Enterprises", "Traders", "LLP", "Retail", "& Sons", "Distributors", "Store"]

SEGMENTS = np.array(["REGULAR", "PRIME", "VIP", "BUSINESS", "STUDENT"], dtype=object)
SEGMENT_P = np.array([0.58, 0.24, 0.04, 0.05, 0.09])
SEGMENT_MULT = {"REGULAR": 1.0, "PRIME": 2.2, "VIP": 4.5, "BUSINESS": 3.0, "STUDENT": 0.8}

PAY_METHODS = np.array(["UPI", "CREDIT_CARD", "DEBIT_CARD", "COD", "NET_BANKING", "WALLET"], dtype=object)
PAY_P = np.array([0.46, 0.14, 0.11, 0.19, 0.05, 0.05])
PAY_REF_PREFIX = {"UPI": "UPI", "CREDIT_CARD": "CC", "DEBIT_CARD": "DC", "COD": "COD", "NET_BANKING": "NB", "WALLET": "WAL"}

# Hour-of-day order weights (IST): quiet nights, lunch bump, evening peak.
HOUR_W = np.array([1.6, 0.9, 0.5, 0.3, 0.3, 0.5, 1.0, 1.8, 2.8, 3.6, 4.2, 4.6,
                   5.0, 5.0, 4.6, 4.4, 4.5, 4.8, 5.4, 6.2, 7.0, 7.4, 6.3, 3.6])
HOUR_W = HOUR_W / HOUR_W.sum()

# (MM-DD start, length in days, demand multiplier, name). Applied to whichever
# year(s) fall inside the window.
SALE_WINDOWS = [
    ("01-17", 6, 1.8, "Republic Day Sale"),
    ("05-02", 5, 1.5, "Summer Sale"),
    ("08-08", 5, 1.7, "Freedom Sale"),
    ("09-23", 10, 2.6, "Festive Mega Sale"),
    ("10-30", 12, 1.6, "Diwali Week"),
    ("12-20", 12, 1.4, "Year End Sale"),
]

ORDER_STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
PAYMENT_STATUSES = ["PENDING", "SUCCESS", "FAILED", "CANCELLED", "REFUNDED", "PARTIALLY_REFUNDED"]

# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
DEFAULT_DQ = {
    # orders (fraction of order rows unless noted)
    "orders.duplicate_exact": 0.010,
    "orders.duplicate_replay": 0.005,
    "orders.null_customer_id": 0.005,
    "orders.null_product_id": 0.003,
    "orders.orphan_product_id": 0.002,
    "orders.invalid_status": 0.005,
    "orders.negative_quantity": 0.003,
    "orders.negative_unit_price": 0.003,
    "orders.bad_date_format": 0.010,
    "orders.future_order_date": 0.002,
    "orders.null_seller_id": 0.004,
    "orders.without_payment": 0.015,      # fraction of distinct orders
    # payments (fraction of payment rows)
    "payments.duplicate_exact": 0.005,
    "payments.duplicate_double_post": 0.005,
    "payments.invalid_amount": 0.006,
    "payments.orphan_order_id": 0.005,
    # customers (fraction of customer rows)
    "customers.invalid_email": 0.020,
    "customers.inconsistent_location": 0.060,
    "customers.bad_date_format": 0.010,
    # products / sellers
    "products.negative_price": 0.003,
    "sellers.inconsistent_location": 0.050,
}


@dataclass
class Config:
    seed: int = 42
    n_customers: int = 50_000
    n_products: int = 10_000
    n_sellers: int = 5_000
    n_orders: int = 500_000
    start_date: str = "2025-12-01"
    days: int = 365
    out_dir: str = "./ecommerce_lake"
    max_rows_per_file: int = 2_500
    fact_files_per_day: tuple = (2, 4)    # orders, payments
    dim_files_per_day: tuple = (1, 2)     # customers, products, sellers
    late_arrival_rate: float = 0.02       # rows that land 2-15 days after the event
    out_of_order_rate: float = 0.01       # orders/payments whose later version lands first
    inject_dq: bool = True
    dq: dict = field(default_factory=lambda: dict(DEFAULT_DQ))

    @property
    def START(self) -> int:
        return to_ns(self.start_date)

    @property
    def END(self) -> int:
        return self.START + self.days * DAY


# --------------------------------------------------------------------------- #
# Name pools
# --------------------------------------------------------------------------- #
FALLBACK_FIRST = ["Aarav", "Vivaan", "Aditya", "Arjun", "Sai", "Reyansh", "Krishna", "Ishaan", "Rohan", "Rahul",
                  "Amit", "Vikram", "Karthik", "Suresh", "Rajesh", "Anil", "Manoj", "Deepak", "Nikhil", "Pranav",
                  "Aanya", "Diya", "Ananya", "Saanvi", "Priya", "Pooja", "Neha", "Sneha", "Kavya", "Divya", "Meera",
                  "Lakshmi", "Anjali", "Riya", "Shreya", "Isha", "Nandini", "Swati", "Pallavi", "Fatima",
                  "Mohammed", "Imran", "Ayesha", "Zoya", "Harpreet", "Gurpreet", "Simran", "Joseph", "Mary", "Thomas"]
FALLBACK_LAST = ["Sharma", "Verma", "Gupta", "Singh", "Kumar", "Patel", "Shah", "Reddy", "Rao", "Nair", "Menon",
                 "Iyer", "Pillai", "Das", "Banerjee", "Chatterjee", "Mukherjee", "Ghosh", "Bose", "Joshi",
                 "Kulkarni", "Deshpande", "Patil", "Jain", "Agarwal", "Mehta", "Chopra", "Kapoor", "Malhotra",
                 "Khan", "Ansari", "Sheikh", "Fernandes", "D'Souza", "Naidu", "Yadav", "Mishra", "Tiwari", "Pandey"]


def name_pools(seed: int):
    if Faker is None:
        return np.array(FALLBACK_FIRST, dtype=object), np.array(FALLBACK_LAST, dtype=object)
    fake = Faker("en_IN")
    Faker.seed(seed)
    first = sorted({fake.first_name() for _ in range(4000)})
    last = sorted({fake.last_name() for _ in range(3000)})
    return np.array(first, dtype=object), np.array(last, dtype=object)


# --------------------------------------------------------------------------- #
# Sellers
# --------------------------------------------------------------------------- #
def build_sellers(cfg: Config, rng, last_pool):
    n, START, END = cfg.n_sellers, cfg.START, cfg.END
    cat = rng.choice(np.array(CAT_NAMES, dtype=object), n, p=CAT_SW)
    pre = rng.random(n) < 0.92
    # make sure every category has established sellers, even on tiny runs
    k = min(n, 2 * len(CAT_NAMES))
    cat[:k] = np.array(CAT_NAMES * 2, dtype=object)[:k]
    pre[:k] = True
    reg = np.where(pre, uniform_ns(rng, to_ns("2016-01-01"), START - 30 * DAY, n),
                   uniform_ns(rng, START, START + int(cfg.days * 0.8) * DAY, n))
    o = np.argsort(reg, kind="stable")
    cat, pre, reg = cat[o], pre[o], reg[o]

    ids = make_ids("SLR", np.arange(1, n + 1), 5)
    city_i = rng.choice(len(CITIES), n, p=CITY_W)
    rating = np.round(np.clip(rng.normal(4.15, 0.42, n), 1.8, 5.0), 1)

    # names: "<Surname|City|Shree Surname> <category word> <suffix>"
    words = np.empty(n, dtype=object)
    for c in CAT_NAMES:
        m = cat == c
        words[m] = rng.choice(np.array(SELLER_WORDS[c], dtype=object), m.sum())
    head = rng.choice(last_pool, n)
    style = rng.random(n)
    head = np.where(style < 0.25, CITY_NAME[city_i], np.where(style < 0.35, "Shree " + head, head))
    suffix = rng.choice(np.array(SELLER_SUFFIX, dtype=object), n)
    name = (pd.Series(head) + " " + pd.Series(words) + " " + pd.Series(suffix)).to_numpy(dtype=object)

    # CDC plan: 4% of established sellers deactivate mid-year; 8% get re-rated
    inactive = pre & (rng.random(n) < 0.04)
    inactive[:len(CAT_NAMES)] = False
    inactive_ts = np.full(n, NAT, dtype=np.int64)
    inactive_ts[inactive] = uniform_ns(rng, START + 30 * DAY, END - 5 * DAY, inactive.sum())
    lo = np.maximum(reg, START) + DAY
    hi = np.where(inactive, inactive_ts, END)
    rerate = (rng.random(n) < 0.08) & (hi > lo + HOUR)
    rating_ts = np.full(n, NAT, dtype=np.int64)
    rating_ts[rerate] = uniform_ns(rng, lo[rerate], hi[rerate] - HOUR)
    new_rating = np.round(np.clip(rating + rng.normal(0, 0.35, n), 1.5, 5.0), 1)

    return dict(n=n, id=ids, cat=cat, pre=pre, reg=reg, city_i=city_i, rating=rating, name=name,
                inactive=inactive, inactive_ts=inactive_ts, rerate=rerate, rating_ts=rating_ts,
                new_rating=new_rating)


def seller_versions(s, cfg: Config):
    n = s["n"]
    idx_parts, ts_parts, ver_parts, status_parts, rating_parts = [], [], [], [], []
    all_i = np.arange(n)
    idx_parts.append(all_i); ts_parts.append(s["reg"]); ver_parts.append(np.ones(n, np.int64))
    status_parts.append(np.full(n, "ACTIVE", dtype=object)); rating_parts.append(s["rating"])
    r = np.nonzero(s["rerate"])[0]
    idx_parts.append(r); ts_parts.append(s["rating_ts"][r]); ver_parts.append(np.full(len(r), 2))
    status_parts.append(np.full(len(r), "ACTIVE", dtype=object)); rating_parts.append(s["new_rating"][r])
    q = np.nonzero(s["inactive"])[0]
    idx_parts.append(q); ts_parts.append(s["inactive_ts"][q])
    ver_parts.append(np.where(s["rerate"][q], 3, 2))
    status_parts.append(np.full(len(q), "INACTIVE", dtype=object))
    rating_parts.append(np.where(s["rerate"][q], s["new_rating"][q], s["rating"][q]))

    idx = np.concatenate(idx_parts)
    ts = np.concatenate(ts_parts)
    df = pd.DataFrame({
        "seller_id": s["id"][idx],
        "seller_name": s["name"][idx],
        "seller_category": s["cat"][idx],
        "seller_city": CITY_NAME[s["city_i"][idx]],
        "seller_state": CITY_STATE[s["city_i"][idx]],
        "seller_rating": np.concatenate(rating_parts),
        "seller_registration_date": fmt_date(s["reg"][idx]),
        "seller_status": np.concatenate(status_parts),
        "created_at": fmt_ts(s["reg"][idx]),
        "updated_at": fmt_ts(ts),
        "record_version": np.concatenate(ver_parts).astype(np.int64),
    })
    initial = (df["record_version"].to_numpy() == 1) & (s["reg"][idx] < cfg.START)
    return df, ts, initial, idx


# --------------------------------------------------------------------------- #
# Products
# --------------------------------------------------------------------------- #
def build_products(cfg: Config, rng, sellers):
    n, START, END = cfg.n_products, cfg.START, cfg.END
    cat = rng.choice(np.array(CAT_NAMES, dtype=object), n, p=CAT_PW)
    sub = np.empty(n, dtype=object); brand = np.empty(n, dtype=object)
    noun = np.empty(n, dtype=object); price = np.zeros(n)
    for c in CAT_NAMES:
        mc = np.nonzero(cat == c)[0]
        subs = list(CATALOG[c]["subs"].items())
        pick = rng.integers(0, len(subs), len(mc))
        for j, (sname, (brands, (lo, hi), nouns)) in enumerate(subs):
            ii = mc[pick == j]
            sub[ii] = sname
            brand[ii] = rng.choice(np.array(brands, dtype=object), len(ii))
            noun[ii] = rng.choice(np.array(nouns, dtype=object), len(ii))
            # log-uniform price inside the sub-category band, skewed to the cheap end
            u = rng.random(len(ii)) ** 1.6
            price[ii] = np.exp(np.log(lo) + u * (np.log(hi) - np.log(lo)))
    price = round_price(price)
    cost = np.round(price * rng.uniform(0.55, 0.85, n), 2)

    pre = rng.random(n) < 0.85
    created = np.where(pre, uniform_ns(rng, to_ns("2018-01-01"), START - DAY, n),
                       uniform_ns(rng, START, END - 20 * DAY, n))

    # each listing has a primary seller from the same category, registered before launch
    seller_i = np.zeros(n, dtype=np.int64)
    for c in CAT_NAMES:
        mc = np.nonzero(cat == c)[0]
        sc = np.nonzero(sellers["cat"] == c)[0]          # already sorted by reg
        sreg = sellers["reg"][sc]
        k = np.searchsorted(sreg, created[mc], side="right")
        early = k == 0
        created[mc[early]] = sreg[0] + uniform_ns(rng, DAY, 10 * DAY, early.sum())
        k[early] = 1
        seller_i[mc] = sc[(rng.random(len(mc)) * k).astype(np.int64)]

    o = np.argsort(created, kind="stable")
    cat, sub, brand, noun, price, cost, created, seller_i = (a[o] for a in (cat, sub, brand, noun, price, cost, created, seller_i))
    ids = make_ids("PRD", np.arange(1, n + 1), 6)

    # product names
    model = (pd.Series(rng.choice(list("ABCDEFGHKLMNPRSTVXZ"), n)) +
             pd.Series(rng.integers(10, 999, n)).astype(str)).to_numpy(dtype=object)
    variant = np.empty(n, dtype=object)
    for c in CAT_NAMES:
        m = cat == c
        variant[m] = rng.choice(np.array(VARIANTS[c], dtype=object), m.sum())
    model = np.where(np.isin(cat, ["Grocery", "Beauty & Personal Care"]), "", model)
    name = (pd.Series(brand) + " " + pd.Series(noun) + " " + pd.Series(model) + " " + pd.Series(variant)).str.replace(r"\s+", " ", regex=True).str.strip()
    books = cat == "Books"
    title = (pd.Series(rng.choice(BOOK_WORDS_A, n)) + " " + pd.Series(rng.choice(BOOK_WORDS_B, n)) + " " +
             pd.Series(variant)).str.strip()
    name = np.where(books, title.to_numpy(dtype=object), name.to_numpy(dtype=object))

    inv = np.where(cat == "Large Appliances", rng.integers(5, 120, n), rng.integers(10, 800, n))
    pop = rng.lognormal(0, 1.3, n) * price ** -0.3

    # price change history (before orders so orders can be priced point-in-time)
    nchg = rng.choice([0, 1, 2, 3], n, p=[0.72, 0.16, 0.08, 0.04])
    rep = np.repeat(np.arange(n), nchg)
    lo = np.maximum(created[rep], START)
    chg_ts = uniform_ns(rng, lo + DAY, END)
    factor = np.where(rng.random(len(rep)) < 0.6, rng.uniform(0.75, 0.95, len(rep)), rng.uniform(1.03, 1.15, len(rep)))
    h = pd.DataFrame({"pidx": rep, "ts": chg_ts, "factor": factor}).sort_values(["pidx", "ts"], kind="stable")
    h["cum"] = h.groupby("pidx")["factor"].cumprod()
    hp = round_price(price[h["pidx"].to_numpy()] * h["cum"].to_numpy())
    floor_ = np.ceil(cost[h["pidx"].to_numpy()] * 0.95)
    h["price"] = np.maximum(hp, floor_)
    hist = pd.concat([pd.DataFrame({"pidx": np.arange(n), "ts": created, "price": price}),
                      h[["pidx", "ts", "price"]]], ignore_index=True)
    hist = hist.sort_values(["pidx", "ts"], kind="stable").reset_index(drop=True)
    hist["version"] = hist.groupby("pidx").cumcount() + 1
    hist["inv"] = np.where(hist["version"] == 1, inv[hist["pidx"]], rng.integers(0, 800, len(hist)))
    hist.loc[(hist["version"] > 1) & (hist["inv"] == 0), "inv"] = 1

    return dict(n=n, id=ids, cat=cat, sub=sub, brand=brand, name=name, price=price, cost=cost,
                created=created, seller_i=seller_i, pop=pop, hist=hist)


def product_versions(p, rng, cfg: Config, last_order_ts):
    """Add terminal status versions (DISCONTINUED / OUT_OF_STOCK) that only happen
    after the product's last order and last price change."""
    hist = p["hist"].copy()
    hist["status"] = "ACTIVE"
    last_ver = hist.groupby("pidx").tail(1).set_index("pidx")
    n = p["n"]
    last_event = np.maximum.reduce([last_order_ts, last_ver["ts"].reindex(np.arange(n)).to_numpy(), np.full(n, cfg.START)])
    roll = rng.random(n)
    term_ts = last_event + uniform_ns(rng, DAY, 30 * DAY, n)
    disc = (roll < 0.025) & (term_ts < cfg.END)
    oos = (roll >= 0.025) & (roll < 0.045) & (term_ts < cfg.END)
    rows = []
    for mask, status in ((disc, "DISCONTINUED"), (oos, "OUT_OF_STOCK")):
        ii = np.nonzero(mask)[0]
        rows.append(pd.DataFrame({
            "pidx": ii, "ts": term_ts[ii], "price": last_ver["price"].reindex(ii).to_numpy(),
            "version": last_ver["version"].reindex(ii).to_numpy() + 1,
            "inv": np.where(status == "OUT_OF_STOCK", 0, rng.integers(0, 50, len(ii))), "status": status}))
    hist = pd.concat([hist] + rows, ignore_index=True).sort_values(["pidx", "version"], kind="stable")
    pi = hist["pidx"].to_numpy()
    ts = hist["ts"].to_numpy(dtype=np.int64)
    df = pd.DataFrame({
        "product_id": p["id"][pi],
        "product_name": p["name"][pi],
        "category": p["cat"][pi],
        "subcategory": p["sub"][pi],
        "brand": p["brand"][pi],
        "cost_price": p["cost"][pi],
        "selling_price": hist["price"].to_numpy(dtype=np.float64),
        "inventory_quantity": hist["inv"].to_numpy(dtype=np.int64),
        "product_status": hist["status"].to_numpy(dtype=object),
        "created_at": fmt_ts(p["created"][pi]),
        "updated_at": fmt_ts(ts),
        "record_version": hist["version"].to_numpy(dtype=np.int64),
    })
    initial = (df["record_version"].to_numpy() == 1) & (p["created"][pi] < cfg.START)
    return df, ts, initial, pi


# --------------------------------------------------------------------------- #
# Customers
# --------------------------------------------------------------------------- #
def build_customers(cfg: Config, rng, first_pool, last_pool):
    n, START = cfg.n_customers, cfg.START
    pre = rng.random(n) < 0.70
    # in-year sign-ups accelerate slightly (growth)
    in_year = START + ((rng.random(n) ** 0.85) * (cfg.days - 2) * DAY).astype(np.int64)
    reg = np.where(pre, uniform_ns(rng, to_ns("2019-01-01"), START - DAY, n), in_year)
    reg = np.sort(reg)
    ids = make_ids("CUST", np.arange(1, n + 1), 7)
    first = rng.choice(first_pool, n)
    last = rng.choice(last_pool, n)
    name = (pd.Series(first) + " " + pd.Series(last)).to_numpy(dtype=object)
    local = (pd.Series(first) + "." + pd.Series(last)).str.lower().str.replace(r"[^a-z.]", "", regex=True)
    domain = rng.choice(np.array(["gmail.com", "yahoo.co.in", "outlook.com", "hotmail.com", "rediffmail.com"], dtype=object),
                        n, p=[0.62, 0.12, 0.12, 0.08, 0.06])
    email = (local + pd.Series(np.arange(1, n + 1)).astype(str) + "@" + pd.Series(domain)).to_numpy(dtype=object)
    phone = make_phone(rng, n)
    city_i = rng.choice(len(CITIES), n, p=CITY_W)
    seg = rng.choice(SEGMENTS, n, p=SEGMENT_P)
    prop = rng.lognormal(0, 1.9, n) * pd.Series(seg).map(SEGMENT_MULT).to_numpy()
    n_addr = rng.choice([1, 2, 3], n, p=[0.62, 0.28, 0.10])
    addr_base = np.cumsum(n_addr) - n_addr
    return dict(n=n, id=ids, reg=reg, name=name, email=email, phone=phone, city_i=city_i, seg=seg,
                prop=prop, n_addr=n_addr, addr_base=addr_base)


def make_phone(rng, n):
    lead = pd.Series(rng.choice(["6", "7", "8", "9"], n))
    return ("+91" + lead + pd.Series(rng.integers(0, 10**9, n), dtype="int64").astype(str).str.zfill(9)).to_numpy(dtype=object)


def customer_versions(c, rng, cfg: Config, last_order_ts):
    n, START, END = c["n"], cfg.START, cfg.END
    city_i = c["city_i"].copy(); phone = c["phone"].copy(); status = np.full(n, "ACTIVE", dtype=object)

    def snap(ii, ver, ts):
        return dict(ii=ii, ver=np.full(len(ii), ver), ts=ts, city_i=city_i[ii].copy(),
                    phone=phone[ii].copy(), status=status[ii].copy())

    parts = [snap(np.arange(n), 1, c["reg"])]
    k = rng.choice([0, 1, 2], n, p=[0.88, 0.10, 0.02])
    lo = np.maximum(c["reg"], START) + DAY
    u = np.sort(rng.random((n, 2)), axis=1)
    upd_ts = lo[:, None] + (u * np.maximum(END - lo, DAY)[:, None]).astype(np.int64)
    last_attr = c["reg"].copy()
    for r in (1, 2):
        ii = np.nonzero((k >= r) & (upd_ts[:, r - 1] < END))[0]
        kind = rng.random(len(ii))
        move = ii[kind < 0.55]
        newphone = ii[(kind >= 0.45)]           # 10% change both
        city_i[move] = (city_i[move] + rng.integers(1, len(CITIES), len(move))) % len(CITIES)
        phone[newphone] = make_phone(rng, len(newphone))
        parts.append(snap(ii, r + 1, upd_ts[ii, r - 1]))
        last_attr[ii] = upd_ts[ii, r - 1]
    # lifecycle end: INACTIVE / BLOCKED only after the customer's last order and update
    ver_now = np.ones(n, np.int64)
    for prt in parts[1:]:
        ver_now[prt["ii"]] = prt["ver"]
    term_ts = np.maximum.reduce([last_order_ts, last_attr, c["reg"], np.full(n, START)]) + uniform_ns(rng, 7 * DAY, 60 * DAY, n)
    roll = rng.random(n)
    term = (roll < 0.035) & (term_ts < END)
    ii = np.nonzero(term)[0]
    status[ii] = np.where(roll[ii] < 0.005, "BLOCKED", "INACTIVE")
    parts.append(dict(ii=ii, ver=ver_now[ii] + 1, ts=term_ts[ii], city_i=city_i[ii].copy(),
                      phone=phone[ii].copy(), status=status[ii].copy()))

    ii = np.concatenate([p_["ii"] for p_ in parts])
    ts = np.concatenate([p_["ts"] for p_ in parts]).astype(np.int64)
    ci = np.concatenate([p_["city_i"] for p_ in parts])
    df = pd.DataFrame({
        "customer_id": c["id"][ii],
        "customer_name": c["name"][ii],
        "email": c["email"][ii],
        "phone": np.concatenate([p_["phone"] for p_ in parts]),
        "city": CITY_NAME[ci],
        "state": CITY_STATE[ci],
        "country": "India",
        "customer_segment": c["seg"][ii],
        "registration_date": fmt_date(c["reg"][ii]),
        "customer_status": np.concatenate([p_["status"] for p_ in parts]),
        "created_at": fmt_ts(c["reg"][ii]),
        "updated_at": fmt_ts(ts),
        "record_version": np.concatenate([p_["ver"] for p_ in parts]).astype(np.int64),
    })
    o = np.lexsort((df["record_version"].to_numpy(), ii))
    df = df.iloc[o].reset_index(drop=True)
    ii, ts = ii[o], ts[o]
    initial = (df["record_version"].to_numpy() == 1) & (c["reg"][ii] < START)
    return df, ts, initial, ii


# --------------------------------------------------------------------------- #
# Orders + payments
# --------------------------------------------------------------------------- #
def day_weights(cfg: Config, rng):
    dates = pd.date_range(cfg.start_date, periods=cfg.days, freq="D")
    w = np.ones(cfg.days)
    w *= np.where(dates.dayofweek >= 5, 1.15, 1.0)
    w *= np.linspace(1.0, 1.25, cfg.days)                    # business growth
    w *= rng.lognormal(0, 0.08, cfg.days)                    # day-to-day noise
    sale = np.zeros(cfg.days, dtype=bool)
    for md, length, mult, _ in SALE_WINDOWS:
        for y in range(dates[0].year, dates[-1].year + 1):
            s = pd.Timestamp(f"{y}-{md}")
            m = (dates >= s) & (dates < s + pd.Timedelta(days=length))
            w[m] *= mult
            sale |= m
    return w / w.sum(), sale


def build_orders(cfg: Config, rng, cust, prod, sell):
    N, START, END = cfg.n_orders, cfg.START, cfg.END
    w, sale_day = day_weights(cfg, rng)
    day = rng.choice(cfg.days, N, p=w)
    hour = rng.choice(24, N, p=HOUR_W)
    ts = START + day.astype(np.int64) * DAY + (hour * 3600 + rng.integers(0, 3600, N)).astype(np.int64) * SEC
    ts = np.minimum(ts, END - 2 * HOUR)
    ts.sort()
    day = ((ts - START) // DAY).astype(np.int64)

    cidx = weighted_prefix_choice(rng, cust["reg"], cust["prop"], ts)
    pidx = weighted_prefix_choice(rng, prod["created"], prod["pop"], ts)
    cat = prod["cat"][pidx]

    # seller: primary listing seller, re-routed if that seller has gone inactive
    sidx = prod["seller_i"][pidx].copy()
    its = sell["inactive_ts"][sidx]
    gone = (its != NAT) & (ts > its)
    for c in CAT_NAMES:
        m = np.nonzero(gone & (cat == c))[0]
        if len(m):
            pool = np.nonzero((sell["cat"] == c) & sell["pre"] & ~sell["inactive"])[0]
            sidx[m] = rng.choice(pool, len(m))

    # point-in-time unit price
    left = pd.DataFrame({"ts": ts, "pidx": pidx, "row": np.arange(N)})
    right = prod["hist"][["ts", "pidx", "price"]].sort_values("ts", kind="stable")
    priced = pd.merge_asof(left, right, on="ts", by="pidx", direction="backward").sort_values("row")
    unit_price = priced["price"].to_numpy(dtype=np.float64)
    assert not np.isnan(unit_price).any(), "price lookup failed"

    seg = cust["seg"][cidx]
    qty = rng.choice([1, 2, 3, 4, 5], N, p=[0.78, 0.14, 0.05, 0.02, 0.01])
    groc = cat == "Grocery"
    qty[groc] = rng.choice([1, 2, 3, 4, 6], groc.sum(), p=[0.45, 0.25, 0.15, 0.1, 0.05])
    bulk = (seg == "BUSINESS") & (rng.random(N) < 0.3) & (cat != "Large Appliances")
    qty[bulk] = qty[bulk] * rng.integers(2, 6, bulk.sum())
    qty[cat == "Large Appliances"] = 1

    sale = sale_day[day]
    gross = qty * unit_price
    has_disc = rng.random(N) < np.where(sale, 0.75, 0.40)
    rate = np.where(sale, rng.uniform(0.10, 0.45, N), rng.uniform(0.05, 0.25, N))
    discount = np.round(gross * rate * has_disc, 2)
    gst = pd.Series(cat).map({c: CATALOG[c]["gst"] for c in CAT_NAMES}).to_numpy(dtype=np.float64)
    tax = np.round((gross - discount) * gst / 100, 2)
    free_ship = np.isin(seg, ["PRIME", "VIP"]) | (gross - discount >= 499)
    shipping = np.where(free_ship, 0.0, 40.0)
    total = np.round(gross - discount + tax + shipping, 2)

    pm = rng.choice(PAY_METHODS, N, p=PAY_P)
    pm[(pm == "COD") & (total > 50_000)] = "CREDIT_CARD"         # COD limit
    prepaid = pm != "COD"

    # outcome
    city_i = cust["city_i"][cidx]
    metro = CITY_METRO[city_i]
    ret_p = pd.Series(cat).map({c: CATALOG[c]["ret"] for c in CAT_NAMES}).to_numpy()
    canc_p = np.where(prepaid, 0.07, 0.13)
    u = rng.random(N)
    outcome = np.where(u < canc_p, "CANCELLED", np.where(u < canc_p + ret_p, "RETURNED", "DELIVERED")).astype(object)
    cancelled = outcome == "CANCELLED"
    pay_fail_cancel = cancelled & prepaid & (rng.random(N) < 0.35)
    retry = prepaid & ~pay_fail_cancel & (rng.random(N) < 0.03)

    # payment timings (needed for cancellation timing on payment failures)
    retry_init = ts + uniform_ns(rng, SEC, 20 * SEC, N)
    retry_fail = retry_init + uniform_ns(rng, 20 * SEC, 90 * SEC, N)
    init = np.where(retry, ts + uniform_ns(rng, 120 * SEC, 360 * SEC, N), ts + uniform_ns(rng, SEC, 20 * SEC, N))
    settle = np.where(pay_fail_cancel, init + uniform_ns(rng, 20 * SEC, 180 * SEC, N), init + uniform_ns(rng, 3 * SEC, 240 * SEC, N))

    # lifecycle timestamps
    cancel_ts = np.where(pay_fail_cancel, settle + uniform_ns(rng, MIN, 20 * MIN, N), ts + uniform_ns(rng, 15 * MIN, 36 * HOUR, N))
    ship_ts = ts + (np.clip(rng.lognormal(np.log(20), 0.5, N), 2, 96) * HOUR).astype(np.int64)
    transit_days = np.clip(rng.lognormal(np.log(np.where(metro, 2.0, 3.4)), 0.45, N), 0.4, 15)
    big = np.isin(cat, ["Large Appliances"]) | (prod["sub"][pidx] == "Furniture")
    transit_days = transit_days + np.where(big, 1.0, 0.0)
    deliv_ts = ship_ts + (transit_days * DAY).astype(np.int64)
    promised_days = np.where(metro, 4, 6) + np.where(big, 2, 0)
    promised = (ts // DAY) * DAY + promised_days.astype(np.int64) * DAY
    return_ts = deliv_ts + uniform_ns(rng, DAY, 10 * DAY, N)
    refund_ts_cancel = cancel_ts + uniform_ns(rng, 2 * HOUR, 5 * DAY, N)
    refund_ts_return = return_ts + uniform_ns(rng, DAY, 6 * DAY, N)

    addr = cust["addr_base"][cidx] + rng.integers(0, cust["n_addr"][cidx]) + 1

    o = dict(N=N, ts=ts, cidx=cidx, pidx=pidx, sidx=sidx, cat=cat, qty=qty, unit_price=unit_price,
             discount=discount, tax=tax, shipping=shipping, total=total, pm=pm, prepaid=prepaid,
             outcome=outcome, pay_fail_cancel=pay_fail_cancel, retry=retry, retry_init=retry_init,
             retry_fail=retry_fail, init=init, settle=settle, cancel_ts=cancel_ts, ship_ts=ship_ts,
             deliv_ts=deliv_ts, promised=promised, return_ts=return_ts, refund_ts_cancel=refund_ts_cancel,
             refund_ts_return=refund_ts_return, addr=addr, sale=sale, metro=metro)
    o["id"] = make_ids("ORD", np.arange(1, N + 1), 9)
    return o


def order_version_rows(o, cfg: Config):
    END = cfg.END
    canc = o["outcome"] == "CANCELLED"
    ret = o["outcome"] == "RETURNED"
    specs = [
        (np.ones(o["N"], bool), 1, "PLACED", o["ts"]),
        (canc & (o["cancel_ts"] < END), 2, "CANCELLED", o["cancel_ts"]),
        (~canc & (o["ship_ts"] < END), 2, "SHIPPED", o["ship_ts"]),
        (~canc & (o["deliv_ts"] < END), 3, "DELIVERED", o["deliv_ts"]),
        (ret & (o["return_ts"] < END), 4, "RETURNED", o["return_ts"]),
    ]
    oi, ver, st, ev = [], [], [], []
    for m, v, s, t in specs:
        ii = np.nonzero(m)[0]
        oi.append(ii); ver.append(np.full(len(ii), v)); st.append(np.full(len(ii), s, dtype=object)); ev.append(t[ii])
    oi = np.concatenate(oi); ver = np.concatenate(ver); st = np.concatenate(st); ev = np.concatenate(ev)
    srt = np.lexsort((ver, oi))
    return oi[srt], ver[srt], st[srt], ev[srt]


def payment_rows(o, cfg: Config, rng):
    """Returns a per-version payment table (ns timestamps kept) and the has_payment mask."""
    END, N = cfg.END, o["N"]
    has_pay = rng.random(N) >= (cfg.dq["orders.without_payment"] if cfg.inject_dq else 0.0)
    canc = o["outcome"] == "CANCELLED"
    ret = o["outcome"] == "RETURNED"
    pre = o["prepaid"]
    fail = o["pay_fail_cancel"]

    # payment master: retry attempts (failed) + main payment per order
    r_i = np.nonzero(o["retry"] & has_pay)[0]
    m_i = np.nonzero(has_pay)[0]
    pay_order = np.concatenate([r_i, m_i])
    pay_init = np.concatenate([o["retry_init"][r_i], o["init"][m_i]])
    is_retry = np.concatenate([np.ones(len(r_i), bool), np.zeros(len(m_i), bool)])
    srt = np.argsort(pay_init, kind="stable")
    pay_order, pay_init, is_retry = pay_order[srt], pay_init[srt], is_retry[srt]
    P = len(pay_order)
    pay_id = make_ids("PAY", np.arange(1, P + 1), 9)
    method = o["pm"][pay_order]
    ref = np.empty(P, dtype=object)
    for m_, pref in PAY_REF_PREFIX.items():
        mm = method == m_
        ref[mm] = (pref + pd.Series(digits(rng, mm.sum(), 12))).to_numpy(dtype=object)

    oi = pay_order
    rows = []  # (payment idx, version, status, ts, refund_amount)

    def add(mask, ver, status, t, refund=None):
        ii = np.nonzero(mask & (t < END))[0]
        rf = np.zeros(len(ii)) if refund is None else refund[ii]
        rows.append((ii, np.full(len(ii), ver), np.full(len(ii), status, dtype=object), t[ii], rf))

    P_all = np.ones(P, bool)
    add(P_all, 1, "PENDING", pay_init)
    # retries: the abandoned first attempt fails
    add(is_retry, 2, "FAILED", o["retry_fail"][oi])
    main = ~is_retry
    pre_o, fail_o, canc_o, ret_o = pre[oi], fail[oi], canc[oi], ret[oi]
    add(main & pre_o & fail_o, 2, "FAILED", o["settle"][oi])
    add(main & pre_o & ~fail_o, 2, "SUCCESS", o["settle"][oi])
    add(main & ~pre_o & ~canc_o, 2, "SUCCESS", o["deliv_ts"][oi])        # COD collected on delivery
    add(main & ~pre_o & canc_o, 2, "CANCELLED", o["cancel_ts"][oi])
    total = o["total"][oi]
    add(main & pre_o & ~fail_o & canc_o, 3, "REFUNDED", o["refund_ts_cancel"][oi], total)
    partial = rng.random(P) < 0.12
    part_amt = np.round(total * rng.uniform(0.3, 0.8, P), 2)
    cod_paid = ~pre_o & (o["deliv_ts"][oi] < END)
    ret_ok = main & ret_o & (pre_o | cod_paid)
    add(ret_ok & ~partial, 3, "REFUNDED", o["refund_ts_return"][oi], total)
    add(ret_ok & partial, 3, "PARTIALLY_REFUNDED", o["refund_ts_return"][oi], part_amt)

    pi = np.concatenate([r[0] for r in rows]); ver = np.concatenate([r[1] for r in rows])
    st = np.concatenate([r[2] for r in rows]); ev = np.concatenate([r[3] for r in rows])
    rf = np.concatenate([r[4] for r in rows])
    srt = np.lexsort((ver, pi))
    pi, ver, st, ev, rf = pi[srt], ver[srt], st[srt], ev[srt], rf[srt]
    return dict(P=P, pay_id=pay_id, pay_order=pay_order, pay_init=pay_init, method=method, ref=ref,
                is_retry=is_retry, pi=pi, ver=ver, status=st, ev=ev, refund=rf), has_pay


# --------------------------------------------------------------------------- #
# Ingestion timing: lag, late arrivals, out-of-order versions
# --------------------------------------------------------------------------- #
def ingestion_times(rng, event_ns, initial_mask, cfg: Config):
    n = len(event_ns)
    lag = (np.clip(rng.lognormal(np.log(90), 0.9, n), 2, 26 * 60) * MIN).astype(np.int64)
    late = (rng.random(n) < cfg.late_arrival_rate) & ~initial_mask
    lag[late] = uniform_ns(rng, 2 * DAY, 15 * DAY, late.sum())
    ing = event_ns + lag
    ing[initial_mask] = cfg.START + uniform_ns(rng, HOUR, 4 * HOUR, initial_mask.sum())
    return ing, late


def force_out_of_order(rng, key_idx, ver, ing, v_early, v_late, rate, lo, hi):
    """For a fraction of keys that have both versions, make the earlier version
    land after the later one."""
    n_keys = key_idx.max() + 1 if len(key_idx) else 0
    pos = np.full((n_keys, 6), -1, dtype=np.int64)
    pos[key_idx, ver] = np.arange(len(key_idx))
    cand = np.nonzero((pos[:, v_early] >= 0) & (pos[:, v_late] >= 0))[0]
    pick = cand[rng.random(len(cand)) < rate]
    a, b = pos[pick, v_early], pos[pick, v_late]
    ing[a] = ing[b] + uniform_ns(rng, lo, hi, len(pick))
    return a


# --------------------------------------------------------------------------- #
# Data-quality injection
# --------------------------------------------------------------------------- #
ALT_TS_FORMATS = ["%d/%m/%Y %H:%M", "%m-%d-%Y %H:%M:%S", "%Y/%m/%d %H:%M:%S", "%d-%b-%Y %I:%M %p", "EPOCH_MS", "%Y-%m-%dT%H:%M:%SZ"]
ALT_DATE_FORMATS = ["%d/%m/%Y", "%m-%d-%Y", "%Y%m%d", "%d-%b-%Y", "%d.%m.%Y"]
BAD_ORDER_STATUSES = np.array(["DELIVERD", "Shipped", "delivered", "CANCELED", "Cancelled ", "UNKNOWN", "N/A", "0", "IN_TRANSIT??"], dtype=object)


class Truth:
    def __init__(self):
        self.parts = []

    def add(self, dataset, issue, keys, versions, detail=""):
        if len(keys) == 0:
            return
        self.parts.append(pd.DataFrame({"dataset": dataset, "issue": issue, "record_key": np.asarray(keys, dtype=object),
                                        "record_version": np.asarray(versions), "detail": detail}))

    def frame(self):
        if not self.parts:
            return pd.DataFrame(columns=["dataset", "issue", "record_key", "record_version", "detail"])
        return pd.concat(self.parts, ignore_index=True)


def chunks(rng, n, rates: dict):
    """Allocate disjoint random row sets for each issue."""
    perm = rng.permutation(n)
    out, start = {}, 0
    for k, r in rates.items():
        cnt = int(round(n * r))
        out[k] = perm[start:start + cnt]
        start += cnt
    return out, perm[start:]


def reformat_ts_strings(rng, ns, formats):
    out = np.empty(len(ns), dtype=object)
    pick = rng.integers(0, len(formats), len(ns))
    for j, f in enumerate(formats):
        m = pick == j
        if not m.any():
            continue
        out[m] = (pd.Series(ns[m] // 1_000_000).astype(str).to_numpy(dtype=object) if f == "EPOCH_MS"
                  else fmt_ts(ns[m], f))
    return out


def messy_location(rng, city, state, rows):
    """Return new (city, state) values for the given rows, broken in realistic ways."""
    c = city[rows].astype(object).copy(); s = state[rows].astype(object).copy()
    kind = rng.integers(0, 6, len(rows))
    cs, ss = pd.Series(c), pd.Series(s)
    alias = cs.map(lambda x: CITY_ALIASES.get(x))
    has_alias = alias.notna().to_numpy()
    pick = rng.integers(0, 3, len(rows))
    alias_val = np.array([a[p % len(a)] if isinstance(a, list) else None for a, p in zip(alias, pick)], dtype=object)
    c = np.where(kind == 0, np.where(has_alias, alias_val, cs.str.lower()), c)
    c = np.where(kind == 1, cs.str.upper(), c)
    c = np.where(kind == 2, "  " + cs + " ", c)
    s = np.where(kind == 3, ss.map(STATE_ABBR), s)
    s = np.where(kind == 4, ss.str.lower(), s)
    both = kind == 5
    c = np.where(both, cs.str.lower().str.strip() + " ", c)
    s = np.where(both, ss.map(STATE_ABBR).str.lower(), s)
    return c, s


def inject_orders(df, ing, rng, cfg: Config, truth: Truth, n_products):
    dq = cfg.dq
    keys = ["orders.null_customer_id", "orders.null_product_id", "orders.orphan_product_id", "orders.invalid_status",
            "orders.negative_quantity", "orders.negative_unit_price", "orders.bad_date_format",
            "orders.future_order_date", "orders.null_seller_id"]
    sets, clean = chunks(rng, len(df), {k: dq[k] for k in keys})
    oid, ver = df["order_id"].to_numpy(), df["record_version"].to_numpy()

    def log(k, rows, detail=""):
        truth.add("orders", k.split(".", 1)[1], oid[rows], ver[rows], detail)

    r = sets["orders.null_customer_id"]; df.loc[r, "customer_id"] = None; log("orders.null_customer_id", r)
    r = sets["orders.null_product_id"]; df.loc[r, "product_id"] = None; log("orders.null_product_id", r)
    r = sets["orders.orphan_product_id"]
    df.loc[r, "product_id"] = make_ids("PRD", n_products + 1 + rng.integers(0, 500, len(r)), 6)
    log("orders.orphan_product_id", r, "product_id not in products")
    r = sets["orders.invalid_status"]; df.loc[r, "order_status"] = rng.choice(BAD_ORDER_STATUSES, len(r))
    log("orders.invalid_status", r)
    r = sets["orders.negative_quantity"]; df.loc[r, "quantity"] = -df.loc[r, "quantity"]; log("orders.negative_quantity", r)
    r = sets["orders.negative_unit_price"]; df.loc[r, "unit_price"] = -df.loc[r, "unit_price"]; log("orders.negative_unit_price", r)
    r = sets["orders.bad_date_format"]
    df.loc[r, "order_date"] = reformat_ts_strings(rng, df.loc[r, "_order_ns"].to_numpy(dtype=np.int64), ALT_TS_FORMATS)
    log("orders.bad_date_format", r, "same instant, non-standard format")
    r = sets["orders.future_order_date"]
    df.loc[r, "order_date"] = fmt_ts(uniform_ns(rng, to_ns("2027-01-01"), to_ns("2030-12-31"), len(r)))
    log("orders.future_order_date", r)
    r = sets["orders.null_seller_id"]; df.loc[r, "seller_id"] = None; log("orders.null_seller_id", r)

    # duplicates, drawn from untouched rows
    n_exact = int(round(len(df) * dq["orders.duplicate_exact"]))
    n_replay = int(round(len(df) * dq["orders.duplicate_replay"]))
    pool = rng.permutation(clean)
    ex, rp = pool[:n_exact], pool[n_exact:n_exact + n_replay]
    dup_ex = df.iloc[ex].copy(); ing_ex = ing[ex].copy()
    dup_rp = df.iloc[rp].copy(); ing_rp = ing[rp] + uniform_ns(rng, DAY, 3 * DAY, len(rp))
    dup_rp["ingestion_timestamp"] = fmt_ts(ing_rp)
    truth.add("orders", "duplicate_exact", oid[ex], ver[ex], "identical row re-delivered")
    truth.add("orders", "duplicate_replay", oid[rp], ver[rp], "same record, re-ingested 1-3 days later")
    df = pd.concat([df, dup_ex, dup_rp], ignore_index=True)
    ing = np.concatenate([ing, ing_ex, ing_rp])
    return df, ing


def inject_payments(df, ing, rng, cfg: Config, truth: Truth, n_orders, n_payments):
    dq = cfg.dq
    sets, clean = chunks(rng, len(df), {"payments.invalid_amount": dq["payments.invalid_amount"]})
    pid, ver = df["payment_id"].to_numpy(), df["record_version"].to_numpy()
    r = sets["payments.invalid_amount"]
    amt = df["transaction_amount"].to_numpy(dtype=object)
    kind = rng.integers(0, 5, len(r))
    vals = amt[r].copy()
    vals = np.where(kind == 0, -vals.astype(float), vals)
    vals = np.where(kind == 1, 0.0, vals)
    vals = np.where(kind == 2, np.round(vals.astype(float) * 100, 2), vals)
    vals = np.where(kind == 3, "N/A", vals)
    vals = np.where(kind == 4, "#VALUE!", vals)
    df["transaction_amount"] = df["transaction_amount"].astype(object)
    df.loc[r, "transaction_amount"] = vals
    detail = np.array(["negative", "zero", "x100 mismatch vs order", "non-numeric N/A", "non-numeric #VALUE!"])[kind]
    truth.parts.append(pd.DataFrame({"dataset": "payments", "issue": "invalid_amount", "record_key": pid[r],
                                     "record_version": ver[r], "detail": detail}))

    pool = rng.permutation(clean)
    n_ex = int(round(len(df) * dq["payments.duplicate_exact"]))
    ex = pool[:n_ex]
    dup_ex = df.iloc[ex].copy(); ing_ex = ing[ex].copy()
    truth.add("payments", "duplicate_exact", pid[ex], ver[ex], "identical row re-delivered")

    # Double posts and orphans copy *whole payments* (every version), so the copies
    # still have a clean PENDING -> ... history. Rates are converted from rows to payments.
    tainted = set(pid[r])
    cand = np.array(sorted(set(pid) - tainted), dtype=object)
    rows_per_pay = len(df) / max(len(set(pid)), 1)
    n_dp = int(round(len(df) * dq["payments.duplicate_double_post"] / rows_per_pay))
    n_or = int(round(len(df) * dq["payments.orphan_order_id"] / rows_per_pay))
    chosen = rng.choice(cand, n_dp + n_or, replace=False)
    dp_ids, or_ids = chosen[:n_dp], chosen[n_dp:]
    dp_map = dict(zip(dp_ids, make_ids("PAY", n_payments + 1 + np.arange(n_dp), 9)))
    or_map = dict(zip(or_ids, make_ids("PAY", n_payments + 1 + n_dp + np.arange(n_or), 9)))

    # double post: the gateway created a second payment record for the same transaction
    dp = np.nonzero(pd.Series(pid).isin(dp_ids).to_numpy())[0]
    dup_dp = df.iloc[dp].copy()
    dup_dp["payment_id"] = dup_dp["payment_id"].map(dp_map)
    shift = pd.Series(pid[dp]).map(dict(zip(dp_ids, uniform_ns(rng, SEC, 5 * SEC, n_dp)))).to_numpy(dtype=np.int64)
    dup_dp["updated_at"] = fmt_ts(dup_dp["_upd_ns"].to_numpy(dtype=np.int64) + shift)
    ing_dp = ing[dp] + shift
    truth.add("payments", "duplicate_double_post", dup_dp["payment_id"].to_numpy(), dup_dp["record_version"].to_numpy(),
              "new payment_id, same transaction_reference/amount as original")

    # orphans: payments for orders the orders extract never contained
    orr = np.nonzero(pd.Series(pid).isin(or_ids).to_numpy())[0]
    orph = df.iloc[orr].copy()
    orph["payment_id"] = orph["payment_id"].map(or_map)
    fake_order = dict(zip(or_ids, make_ids("ORD", n_orders + 1 + rng.integers(0, max(1, n_orders // 50), n_or), 9)))
    fake_ref = dict(zip(or_ids, digits(rng, n_or, 12)))
    orph["order_id"] = pd.Series(pid[orr]).map(fake_order).to_numpy(dtype=object)
    orph["transaction_reference"] = (orph["transaction_reference"].astype(str).str.extract(r"^([A-Z]+)")[0].to_numpy(dtype=object)
                                     + pd.Series(pid[orr]).map(fake_ref).to_numpy(dtype=object))
    ing_or = ing[orr].copy()
    truth.add("payments", "orphan_order_id", orph["payment_id"].to_numpy(), orph["record_version"].to_numpy(),
              "order_id not in orders")

    df = pd.concat([df, dup_ex, dup_dp, orph], ignore_index=True)
    ing = np.concatenate([ing, ing_ex, ing_dp, ing_or])
    return df, ing


def inject_customers(df, rng, cfg: Config, truth: Truth):
    dq = cfg.dq
    sets, _ = chunks(rng, len(df), {k: dq[k] for k in ["customers.invalid_email", "customers.inconsistent_location",
                                                         "customers.bad_date_format"]})
    cid, ver = df["customer_id"].to_numpy(), df["record_version"].to_numpy()
    r = sets["customers.invalid_email"]
    e = pd.Series(df.loc[r, "email"].to_numpy(dtype=object))
    kind = rng.integers(0, 5, len(r))
    bad = np.select([kind == 0, kind == 1, kind == 2, kind == 3],
                    [e.str.replace("@", "", regex=False), e.str.replace("@", "@@", regex=False),
                     e.str.replace(".", " ", n=1, regex=False), e.str.replace(r"@.*$", "@", regex=True)],
                    e.str.replace(r"\.[a-z]+$", "", regex=True))
    df.loc[r, "email"] = bad
    truth.parts.append(pd.DataFrame({"dataset": "customers", "issue": "invalid_email", "record_key": cid[r],
                                     "record_version": ver[r],
                                     "detail": np.array(["missing @", "double @@", "space in address", "missing domain", "missing TLD"])[kind]}))
    r = sets["customers.inconsistent_location"]
    c, s = messy_location(rng, df["city"].to_numpy(dtype=object), df["state"].to_numpy(dtype=object), r)
    df.loc[r, "city"] = c; df.loc[r, "state"] = s
    # a sliver of country noise rides along with the location issue
    cn = r[rng.random(len(r)) < 0.15]
    df.loc[cn, "country"] = rng.choice(np.array(["IN", "india", "INDIA", "Bharat"], dtype=object), len(cn))
    truth.add("customers", "inconsistent_location", cid[r], ver[r], "case/alias/abbreviation/whitespace")
    r = sets["customers.bad_date_format"]
    df.loc[r, "registration_date"] = reformat_ts_strings(rng, df.loc[r, "_reg_ns"].to_numpy(dtype=np.int64), ALT_DATE_FORMATS)
    truth.add("customers", "bad_date_format", cid[r], ver[r], "registration_date in non-standard format")
    return df


def inject_products(df, rng, cfg: Config, truth: Truth):
    sets, _ = chunks(rng, len(df), {"products.negative_price": cfg.dq["products.negative_price"]})
    r = sets["products.negative_price"]
    df.loc[r, "selling_price"] = -df.loc[r, "selling_price"]
    truth.add("products", "negative_price", df["product_id"].to_numpy()[r], df["record_version"].to_numpy()[r])
    return df


def inject_sellers(df, rng, cfg: Config, truth: Truth):
    sets, _ = chunks(rng, len(df), {"sellers.inconsistent_location": cfg.dq["sellers.inconsistent_location"]})
    r = sets["sellers.inconsistent_location"]
    c, s = messy_location(rng, df["seller_city"].to_numpy(dtype=object), df["seller_state"].to_numpy(dtype=object), r)
    df.loc[r, "seller_city"] = c; df.loc[r, "seller_state"] = s
    truth.add("sellers", "inconsistent_location", df["seller_id"].to_numpy()[r], df["record_version"].to_numpy()[r])
    return df


# --------------------------------------------------------------------------- #
# Writer
# --------------------------------------------------------------------------- #
def write_partitioned(df, ing_ns, entity, root: Path, rng, files_range, max_rows):
    order = np.argsort(ing_ns, kind="stable")
    df = df.iloc[order].reset_index(drop=True)
    df["ingestion_timestamp"] = fmt_ts(ing_ns[order])
    dates = fmt_date(ing_ns[order])
    keep = [c for c in df.columns if not c.startswith("_") and c not in ("ingestion_timestamp", "record_version")]
    keep += ["ingestion_timestamp", "record_version"]
    uniq, starts = np.unique(dates, return_index=True)
    bounds = list(starts) + [len(df)]
    n_files, n_bytes = 0, 0
    for d, a, b in zip(uniq, bounds[:-1], bounds[1:]):
        n = b - a
        k = max(int(rng.integers(files_range[0], files_range[1] + 1)), math.ceil(n / max_rows))
        k = max(1, min(k, n))
        cuts = np.sort(rng.choice(np.arange(1, n), k - 1, replace=False)) if k > 1 else np.array([], dtype=int)
        edges = [0] + list(cuts) + [n]
        part_dir = root / "raw" / entity / f"ingestion_date={d}"
        part_dir.mkdir(parents=True, exist_ok=True)
        ymd = d.replace("-", "")
        for i, (x, y) in enumerate(zip(edges[:-1], edges[1:]), start=1):
            path = part_dir / f"{entity}_{ymd}_part-{i:03d}.csv"
            df.iloc[a + x:a + y][keep].to_csv(path, index=False, float_format="%.2f")
            n_files += 1
            n_bytes += path.stat().st_size
    return dict(files=n_files, partitions=len(uniq), mb=round(n_bytes / 1e6, 1),
                first_partition=str(uniq[0]), last_partition=str(uniq[-1]))


# --------------------------------------------------------------------------- #
# Main pipeline
# --------------------------------------------------------------------------- #
def pct(x):
    return round(100.0 * x, 3)


def generate(cfg: Config):
    t0 = time.time()
    rng = np.random.default_rng(cfg.seed)
    root = Path(cfg.out_dir)
    if (root / "raw").exists():
        shutil.rmtree(root / "raw")
    (root / "_meta").mkdir(parents=True, exist_ok=True)

    def step(msg):
        print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)

    first_pool, last_pool = name_pools(cfg.seed)
    step(f"name pools: {len(first_pool)} first / {len(last_pool)} last names (faker={'yes' if Faker else 'no'})")
    sell = build_sellers(cfg, rng, last_pool); step(f"sellers: {sell['n']:,}")
    prod = build_products(cfg, rng, sell); step(f"products: {prod['n']:,} (+{len(prod['hist']) - prod['n']:,} price changes)")
    cust = build_customers(cfg, rng, first_pool, last_pool); step(f"customers: {cust['n']:,}")
    o = build_orders(cfg, rng, cust, prod, sell); step(f"orders: {o['N']:,}")

    # ---------------- validation on clean, in-memory data ----------------
    checks = []

    def check(name, ok, detail=""):
        checks.append({"check": name, "passed": bool(ok), "detail": detail})

    check("no order before customer registration", (o["ts"] >= cust["reg"][o["cidx"]]).all())
    check("no order before product launch", (o["ts"] >= prod["created"][o["pidx"]]).all())
    s_reg = sell["reg"][o["sidx"]]; s_in = sell["inactive_ts"][o["sidx"]]
    check("no order routed to a seller before registration or after deactivation",
          ((o["ts"] >= s_reg) & ((s_in == NAT) | (o["ts"] <= s_in))).all())
    check("seller category matches product category", (sell["cat"][o["sidx"]] == o["cat"]).all())
    recompute = np.round(o["qty"] * o["unit_price"] - o["discount"] + o["tax"] + o["shipping"], 2)
    check("order total = qty*unit_price - discount + tax + shipping", np.allclose(recompute, o["total"], atol=0.011))

    # ---------------- orders ----------------
    oi, over, ost, oev = order_version_rows(o, cfg)
    check("order versions have non-decreasing event time", (np.diff(oev)[np.diff(oi) == 0] >= 0).all())
    last_ord_c = np.full(cust["n"], NAT, dtype=np.int64); np.maximum.at(last_ord_c, o["cidx"], o["ts"])
    last_ord_p = np.full(prod["n"], NAT, dtype=np.int64); np.maximum.at(last_ord_p, o["pidx"], o["ts"])
    last_ord_p = np.where(last_ord_p == NAT, prod["created"], last_ord_p)

    order_ts_str = fmt_ts(o["ts"])
    deliv = np.where(np.isin(ost, ["DELIVERED", "RETURNED"]), o["deliv_ts"][oi], NAT)
    odf = pd.DataFrame({
        "order_id": o["id"][oi],
        "customer_id": cust["id"][o["cidx"][oi]],
        "product_id": prod["id"][o["pidx"][oi]],
        "seller_id": sell["id"][o["sidx"][oi]],
        "order_status": ost,
        "quantity": o["qty"][oi].astype(np.int64),
        "unit_price": o["unit_price"][oi],
        "discount": o["discount"][oi],
        "tax": o["tax"][oi],
        "shipping_cost": o["shipping"][oi],
        "payment_method": o["pm"][oi],
        "order_date": order_ts_str[oi],
        "order_updated_at": fmt_ts(oev),
        "delivery_date": fmt_date(deliv),
        "promised_delivery_date": fmt_date(o["promised"])[oi],
        "shipping_address_id": make_ids("ADR", o["addr"], 8)[oi],
        "created_at": order_ts_str[oi],
        "updated_at": None,
        "ingestion_timestamp": None,
        "record_version": over.astype(np.int64),
        "_order_ns": o["ts"][oi],
    })
    odf["updated_at"] = odf["order_updated_at"]
    o_ing, o_late = ingestion_times(rng, oev, np.zeros(len(oi), bool), cfg)
    ooo_o = force_out_of_order(rng, oi, over, o_ing, 2, 3, cfg.out_of_order_rate, HOUR, 2 * DAY)
    step(f"order versions: {len(odf):,}")

    # ---------------- payments ----------------
    pay, has_pay = payment_rows(o, cfg, rng)
    po = pay["pay_order"][pay["pi"]]
    pdf = pd.DataFrame({
        "payment_id": pay["pay_id"][pay["pi"]],
        "order_id": o["id"][po],
        "customer_id": cust["id"][o["cidx"][po]],
        "payment_method": pay["method"][pay["pi"]],
        "transaction_amount": o["total"][po],
        "payment_status": pay["status"],
        "transaction_timestamp": fmt_ts(pay["pay_init"])[pay["pi"]],
        "refund_amount": np.round(pay["refund"], 2),
        "transaction_reference": pay["ref"][pay["pi"]],
        "created_at": fmt_ts(pay["pay_init"])[pay["pi"]],
        "updated_at": fmt_ts(pay["ev"]),
        "ingestion_timestamp": None,
        "record_version": pay["ver"].astype(np.int64),
        "_upd_ns": pay["ev"],
    })
    p_ing, p_late = ingestion_times(rng, pay["ev"], np.zeros(len(pdf), bool), cfg)
    ooo_p = force_out_of_order(rng, pay["pi"], pay["ver"], p_ing, 1, 2, cfg.out_of_order_rate, 10 * MIN, DAY)
    check("every payment amount equals its order total", np.allclose(pdf["transaction_amount"], o["total"][po]))
    step(f"payments: {pay['P']:,} payments / {len(pdf):,} versions")

    # ---------------- dimensions ----------------
    cdf, c_ev, c_init, c_ii = customer_versions(cust, rng, cfg, last_ord_c)
    cdf["_reg_ns"] = cust["reg"][c_ii]
    c_ing, c_late = ingestion_times(rng, c_ev, c_init, cfg)
    pdf_prod, pr_ev, pr_init, pr_ii = product_versions(prod, rng, cfg, last_ord_p)
    pr_ing, pr_late = ingestion_times(rng, pr_ev, pr_init, cfg)
    sdf, s_ev, s_init, s_ii = seller_versions(sell, cfg)
    s_ing, s_late = ingestion_times(rng, s_ev, s_init, cfg)
    step(f"customer versions {len(cdf):,} | product versions {len(pdf_prod):,} | seller versions {len(sdf):,}")

    # clean-state facts for the summary (before DQ)
    final_ver = pd.DataFrame({"oi": oi, "st": ost}).groupby("oi").tail(1)
    latest_order_status = final_ver["st"].value_counts(normalize=True).round(4).to_dict()
    pay_final = pd.DataFrame({"pi": pay["pi"], "st": pay["status"]}).groupby("pi").tail(1)
    latest_payment_status = pay_final["st"].value_counts(normalize=True).round(4).to_dict()
    delivered = np.isin(o["outcome"], ["DELIVERED", "RETURNED"]) & (o["deliv_ts"] < cfg.END)
    on_time = (o["deliv_ts"] // DAY <= o["promised"] // DAY)[delivered].mean()
    daily = np.bincount(((o["ts"] - cfg.START) // DAY).astype(int), minlength=cfg.days)
    orders_per_cust = np.bincount(o["cidx"], minlength=cust["n"])
    buyers = (orders_per_cust > 0).sum()

    # ---------------- inject data-quality issues ----------------
    truth = Truth()
    for name, key, ver_, mask in (("orders", odf["order_id"].to_numpy(), over, o_late),
                                  ("payments", pdf["payment_id"].to_numpy(), pay["ver"], p_late),
                                  ("customers", cdf["customer_id"].to_numpy(), cdf["record_version"].to_numpy(), c_late),
                                  ("products", pdf_prod["product_id"].to_numpy(), pdf_prod["record_version"].to_numpy(), pr_late),
                                  ("sellers", sdf["seller_id"].to_numpy(), sdf["record_version"].to_numpy(), s_late)):
        truth.add(name, "late_arriving", key[mask], ver_[mask], "ingested 2-15 days after the event")
    truth.add("orders", "out_of_order", odf["order_id"].to_numpy()[ooo_o], over[ooo_o], "SHIPPED version lands after DELIVERED")
    truth.add("payments", "out_of_order", pdf["payment_id"].to_numpy()[ooo_p], pay["ver"][ooo_p], "PENDING version lands after its successor")
    no_pay = np.nonzero(~has_pay)[0]
    truth.add("orders", "without_payment", o["id"][no_pay], np.ones(len(no_pay), int), "order has no payment rows")

    base_rows = {"orders": len(odf), "payments": len(pdf), "customers": len(cdf), "products": len(pdf_prod), "sellers": len(sdf)}
    if cfg.inject_dq:
        odf, o_ing = inject_orders(odf, o_ing, rng, cfg, truth, prod["n"])
        pdf, p_ing = inject_payments(pdf, p_ing, rng, cfg, truth, o["N"], pay["P"])
        cdf = inject_customers(cdf, rng, cfg, truth)
        pdf_prod = inject_products(pdf_prod, rng, cfg, truth)
        sdf = inject_sellers(sdf, rng, cfg, truth)
        step("data-quality issues injected")

    # ---------------- write ----------------
    outputs = {}
    for entity, df, ing, fr in (("orders", odf, o_ing, cfg.fact_files_per_day),
                                ("payments", pdf, p_ing, cfg.fact_files_per_day),
                                ("customers", cdf, c_ing, cfg.dim_files_per_day),
                                ("products", pdf_prod, pr_ing, cfg.dim_files_per_day),
                                ("sellers", sdf, s_ing, cfg.dim_files_per_day)):
        info = write_partitioned(df, ing, entity, root, rng, fr, cfg.max_rows_per_file)
        info["rows"] = int(len(df))
        outputs[entity] = info
        step(f"wrote {entity}: {info['rows']:,} rows, {info['files']} files, {info['partitions']} partitions, {info['mb']} MB")

    # ---------------- post-write checks & summary ----------------
    tdf = truth.frame()
    tdf.to_csv(root / "_meta" / "dq_ground_truth.csv", index=False)
    cust_ids = set(cust["id"]); prod_ids = set(prod["id"]); sell_ids = set(sell["id"]); ord_ids = set(o["id"])
    oc = odf["customer_id"].dropna(); op = odf["product_id"].dropna(); os_ = odf["seller_id"].dropna()
    check("non-null orders.customer_id all exist in customers", oc.isin(cust_ids).all())
    check("non-null orders.seller_id all exist in sellers", os_.isin(sell_ids).all())
    orphan_p = int((~op.isin(prod_ids)).sum())
    check("orders.product_id orphans == injected count",
          orphan_p == int((tdf["issue"] == "orphan_product_id").sum()), f"{orphan_p} orphan rows")
    orphan_pay = int((~pdf["order_id"].isin(ord_ids)).sum())
    check("payments.order_id orphans == injected count",
          orphan_pay == int((tdf["issue"] == "orphan_order_id").sum()), f"{orphan_pay} orphan rows")
    no_pay_obs = len(ord_ids - set(pdf["order_id"]))
    check("orders without payments == injected count", no_pay_obs == len(no_pay), f"{no_pay_obs} orders")
    check("payment refund never exceeds amount (clean rows)", (pay["refund"] <= o["total"][po] + 0.01).all())
    for name, df in (("orders", odf), ("payments", pdf), ("customers", cdf), ("products", pdf_prod), ("sellers", sdf)):
        key = df.columns[0]
        v1 = df.loc[df["record_version"] == 1, key].nunique()
        check(f"{name}: every key has a version 1", v1 == df[key].nunique(), f"{df[key].nunique():,} keys")

    dq_counts = (tdf.groupby(["dataset", "issue"]).size().rename("rows").reset_index())
    dq_counts["pct_of_clean_rows"] = [
        pct(r / (o["N"] if i == "without_payment" else base_rows[d])) for d, i, r in dq_counts[["dataset", "issue", "rows"]].itertuples(index=False)]
    summary = {
        "config": {k: (list(v) if isinstance(v, tuple) else v) for k, v in asdict(cfg).items()},
        "window": {"start": cfg.start_date, "end_exclusive": str(pd.Timestamp(cfg.END).date())},
        "entities": {
            "orders": {"distinct_orders": int(o["N"]), "versions_clean": base_rows["orders"]},
            "payments": {"distinct_payments": int(pay["P"]), "versions_clean": base_rows["payments"],
                         "retry_attempts": int(pay["is_retry"].sum())},
            "customers": {"distinct": int(cust["n"]), "versions_clean": base_rows["customers"], "with_orders": int(buyers)},
            "products": {"distinct": int(prod["n"]), "versions_clean": base_rows["products"]},
            "sellers": {"distinct": int(sell["n"]), "versions_clean": base_rows["sellers"]},
        },
        "outputs": outputs,
        "distributions": {
            "latest_order_status": latest_order_status,
            "latest_payment_status": latest_payment_status,
            "payment_method": pd.Series(o["pm"]).value_counts(normalize=True).round(4).to_dict(),
            "customer_segment": pd.Series(cust["seg"]).value_counts(normalize=True).round(4).to_dict(),
            "orders_by_category": pd.Series(o["cat"]).value_counts(normalize=True).round(4).to_dict(),
        },
        "business_sanity": {
            "gmv_all_orders_inr": round(float(o["total"].sum()), 2),
            "avg_order_value_inr": round(float(o["total"].mean()), 2),
            "median_order_value_inr": round(float(np.median(o["total"])), 2),
            "orders_per_day_min_avg_max": [int(daily.min()), round(float(daily.mean()), 1), int(daily.max())],
            "repeat_purchase_rate": round(float((orders_per_cust >= 2).sum() / max(buyers, 1)), 4),
            "on_time_delivery_rate": round(float(on_time), 4),
            "orders_in_sale_windows": round(float(o["sale"].mean()), 4),
        },
        "cdc": {
            "late_arriving_rows": {k: int(v.sum()) for k, v in (("orders", o_late), ("payments", p_late), ("customers", c_late),
                                                               ("products", pr_late), ("sellers", s_late))},
            "out_of_order_orders": int(len(ooo_o)), "out_of_order_payments": int(len(ooo_p)),
            "order_versions": pd.Series(over).value_counts().sort_index().to_dict(),
        },
        "data_quality": dq_counts.to_dict(orient="records"),
        "validation_checks": checks,
        "runtime_seconds": round(time.time() - t0, 1),
    }
    with open(root / "_meta" / "generation_summary.json", "w") as f:
        json.dump(summary, f, indent=2, default=lambda x: x.item() if hasattr(x, "item") else str(x))

    print("\nValidation checks")
    for c in checks:
        print(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['check']} {('- ' + c['detail']) if c['detail'] else ''}")
    print("\nInjected issues (rows, % of clean rows)")
    for r in dq_counts.itertuples(index=False):
        print(f"  {r.dataset:<10} {r.issue:<24} {r.rows:>8,}  {r.pct_of_clean_rows:>7.3f}%")
    step(f"done -> {root.resolve()}")
    return summary


def parse_args():
    ap = argparse.ArgumentParser(description="Generate a synthetic e-commerce raw zone (CSV) for Glue/PySpark ETL practice.")
    ap.add_argument("--out", default="./ecommerce_lake", help="output folder (default ./ecommerce_lake)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--scale", type=float, default=1.0, help="multiply every record count (e.g. 0.05 for a quick test)")
    ap.add_argument("--orders", type=int, default=500_000)
    ap.add_argument("--customers", type=int, default=50_000)
    ap.add_argument("--products", type=int, default=10_000)
    ap.add_argument("--sellers", type=int, default=5_000)
    ap.add_argument("--start-date", default="2025-12-01", help="first day of the 12-month window")
    ap.add_argument("--days", type=int, default=365)
    ap.add_argument("--max-rows-per-file", type=int, default=2_500)
    ap.add_argument("--no-dq", action="store_true", help="skip data-quality injection (clean data)")
    return ap.parse_args()


if __name__ == "__main__":
    a = parse_args()
    sc = lambda x: max(10, int(round(x * a.scale)))
    cfg = Config(seed=a.seed, n_orders=sc(a.orders), n_customers=sc(a.customers), n_products=sc(a.products),
                 n_sellers=max(30, sc(a.sellers)), start_date=a.start_date, days=a.days, out_dir=a.out,
                 max_rows_per_file=a.max_rows_per_file, inject_dq=not a.no_dq)
    generate(cfg)
