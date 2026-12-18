"""
FurnishFusion - Cloud-Native Furniture Marketplace
------------------------------------------------
Backend application built with Python Flask and Boto3 for AWS integration:
  - Amazon DynamoDB (Users, Products, Cart, Orders)
  - Amazon SNS (Automated Purchase Confirmation Notifications)
  - AWS IAM (Automatic EC2 Instance Role / Boto3 Credential Chain + STS Identity Check)
  - Amazon EC2 (ELB /health check, 0.0.0.0 WSGI-ready deployment)

Includes automatic Local Demo Mode fallback (local_db.json) when running locally
without AWS credentials or DynamoDB tables configured.
"""

from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Configuration & App Initialization
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

app = Flask(__name__, template_folder=str(BASE_DIR / "templates"))
app.secret_key = os.getenv("FLASK_SECRET_KEY", "furnishfusion-dev-secret-change-in-prod")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
STORAGE_MODE_PREF = os.getenv("STORAGE_MODE", "auto").lower()  # auto | aws | local
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
S3_ASSET_BASE_URL = os.getenv("S3_ASSET_BASE_URL", "").strip()

USERS_TABLE_NAME = os.getenv("DYNAMODB_USERS_TABLE", "FurnishFusion_Users")
PRODUCTS_TABLE_NAME = os.getenv("DYNAMODB_PRODUCTS_TABLE", "FurnishFusion_Products")
CART_TABLE_NAME = os.getenv("DYNAMODB_CART_TABLE", "FurnishFusion_Cart")
ORDERS_TABLE_NAME = os.getenv("DYNAMODB_ORDERS_TABLE", "FurnishFusion_Orders")

LOCAL_DB_PATH = BASE_DIR / "local_db.json"

CATEGORIES = [
    "Living Room",
    "Bedroom",
    "Dining",
    "Office",
    "Lighting",
    "Outdoor",
]

PROMO_CODES = {
    "FUSION10": 0.10,
    "WELCOME15": 0.15,
}

# ---------------------------------------------------------------------------
# Sample Seed Catalog & Demo Accounts
# ---------------------------------------------------------------------------
SEED_PRODUCTS = [
    {
        "product_id": "ff-sofa-001",
        "name": "Nordic Haven 3-Seater Sofa",
        "category": "Living Room",
        "price": 1299.00,
        "original_price": 1549.00,
        "material": "Bouclé Fabric & Solid White Oak",
        "color": "Warm Ivory",
        "dimensions": "224 cm W × 92 cm D × 78 cm H",
        "stock": 14,
        "rating": 4.9,
        "reviews_count": 128,
        "badge": "Bestseller",
        "svg_type": "sofa",
        "image_url": "",
        "description": (
            "Designed for effortless lounging, the Nordic Haven Sofa pairs kiln-dried "
            "white oak legs with stain-resistant Belgian bouclé upholstery and plush "
            "high-resilience cushions."
        ),
    },
    {
        "product_id": "ff-chair-002",
        "name": "Kyoto Lounge Accent Armchair",
        "category": "Living Room",
        "price": 549.00,
        "original_price": 629.00,
        "material": "Smoked Ash Wood & Linen",
        "color": "Terracotta Rust",
        "dimensions": "76 cm W × 81 cm D × 74 cm H",
        "stock": 22,
        "rating": 4.8,
        "reviews_count": 86,
        "badge": "New Arrival",
        "svg_type": "armchair",
        "image_url": "",
        "description": (
            "A sculptural mid-century reading chair featuring gently angled solid ash "
            "armrests and breathable woven linen cushions that mold to your posture."
        ),
    },
    {
        "product_id": "ff-table-003",
        "name": "Solstice Travertine Coffee Table",
        "category": "Living Room",
        "price": 469.00,
        "original_price": 520.00,
        "material": "Honed Travertine & Walnut",
        "color": "Sandstone",
        "dimensions": "120 cm W × 65 cm D × 38 cm H",
        "stock": 9,
        "rating": 4.7,
        "reviews_count": 54,
        "badge": "Limited",
        "svg_type": "coffee_table",
        "image_url": "",
        "description": (
            "Organic matte-honed travertine rests atop fluted American walnut pillars, "
            "creating a grounded architectural centerpiece for modern living rooms."
        ),
    },
    {
        "product_id": "ff-bed-004",
        "name": "Aurelia King Platform Bed",
        "category": "Bedroom",
        "price": 1490.00,
        "original_price": 1750.00,
        "material": "Solid Walnut & Upholstered Headboard",
        "color": "Espresso Walnut",
        "dimensions": "215 cm L × 198 cm W × 104 cm H",
        "stock": 7,
        "rating": 4.9,
        "reviews_count": 112,
        "badge": "Bestseller",
        "svg_type": "bed",
        "image_url": "",
        "description": (
            "Low-profile platform bed crafted from sustainably harvested walnut with "
            "noise-free slatted support and a soft curved oatmeal headboard."
        ),
    },
    {
        "product_id": "ff-night-005",
        "name": "Fjord Fluted 2-Drawer Nightstand",
        "category": "Bedroom",
        "price": 329.00,
        "original_price": 389.00,
        "material": "FSC-Certified White Oak",
        "color": "Natural Oak",
        "dimensions": "52 cm W × 42 cm D × 56 cm H",
        "stock": 18,
        "rating": 4.6,
        "reviews_count": 41,
        "badge": "Eco Craft",
        "svg_type": "nightstand",
        "image_url": "",
        "description": (
            "Soft-close fluted drawers, brass pull hardware, and an integrated rear cable "
            "pass-through keep bedside essentials clutter-free."
        ),
    },
    {
        "product_id": "ff-dining-006",
        "name": "Vero Extendable Dining Table",
        "category": "Dining",
        "price": 1180.00,
        "original_price": 1390.00,
        "material": "Solid European Oak",
        "color": "Honey Oak",
        "dimensions": "180–240 cm L × 95 cm W × 76 cm H",
        "stock": 11,
        "rating": 4.8,
        "reviews_count": 93,
        "badge": "Bestseller",
        "svg_type": "dining_table",
        "image_url": "",
        "description": (
            "Seats 6 comfortably every day and expands effortlessly to host 10 guests "
            "with a concealed butterfly leaf and chamfered tabletop edges."
        ),
    },
    {
        "product_id": "ff-dchair-007",
        "name": "Milan Wishbone Dining Chair (Set of 2)",
        "category": "Dining",
        "price": 395.00,
        "original_price": 450.00,
        "material": "Steam-Bent Beech & Woven Paper Cord",
        "color": "Sage & Natural",
        "dimensions": "55 cm W × 51 cm D × 77 cm H",
        "stock": 26,
        "rating": 4.8,
        "reviews_count": 67,
        "badge": "Eco Craft",
        "svg_type": "dining_chair",
        "image_url": "",
        "description": (
            "Hand-woven Danish cord seats paired with steam-bent beechwood frames offer "
            "ergonomic support through long dinner conversations."
        ),
    },
    {
        "product_id": "ff-desk-008",
        "name": "Atelier Standing Studio Desk",
        "category": "Office",
        "price": 789.00,
        "original_price": 899.00,
        "material": "Bamboo Top & Matte Steel Frame",
        "color": "Caramel Bamboo",
        "dimensions": "150 cm W × 75 cm D × 65–125 cm H",
        "stock": 16,
        "rating": 4.9,
        "reviews_count": 145,
        "badge": "Bestseller",
        "svg_type": "desk",
        "image_url": "",
        "description": (
            "Whisper-quiet dual-motor sit-stand desk with 4 programmable height presets, "
            "under-desk cable tray, and sustainably pressed bamboo surface."
        ),
    },
    {
        "product_id": "ff-shelf-009",
        "name": "Modular Arch Bookcase",
        "category": "Office",
        "price": 620.00,
        "original_price": 699.00,
        "material": "Powder-Coated Steel & Walnut Veneer",
        "color": "Matte Charcoal",
        "dimensions": "100 cm W × 36 cm D × 185 cm H",
        "stock": 10,
        "rating": 4.7,
        "reviews_count": 38,
        "badge": "New Arrival",
        "svg_type": "bookshelf",
        "image_url": "",
        "description": (
            "Open architectural shelving with warm walnut shelves and a lower cabinet "
            "compartment for storing office files, ceramics, and vinyl."
        ),
    },
    {
        "product_id": "ff-lamp-010",
        "name": "Lumina Brass Arc Floor Lamp",
        "category": "Lighting",
        "price": 279.00,
        "original_price": 329.00,
        "material": "Brushed Brass & Marble Base",
        "color": "Aged Brass",
        "dimensions": "42 cm W × 110 cm Reach × 205 cm H",
        "stock": 25,
        "rating": 4.8,
        "reviews_count": 79,
        "badge": "New Arrival",
        "svg_type": "lamp",
        "image_url": "",
        "description": (
            "Anchored by a solid Carrara marble cylinder, this sweeping brass arc lamp "
            "casts warm diffused ambient light over sofas or reading nooks."
        ),
    },
    {
        "product_id": "ff-outdoor-011",
        "name": "Capri Teak Patio Lounge Set",
        "category": "Outdoor",
        "price": 1350.00,
        "original_price": 1590.00,
        "material": "Grade-A Teak & Sunbrella Cushions",
        "color": "Weathered Teak & Sand",
        "dimensions": "165 cm W × 85 cm D × 72 cm H",
        "stock": 6,
        "rating": 4.9,
        "reviews_count": 52,
        "badge": "Limited",
        "svg_type": "outdoor_lounge",
        "image_url": "",
        "description": (
            "Built to weather all seasons with UV-resistant quick-dry cushions and "
            "naturally oil-rich Grade-A teak joinery."
        ),
    },
    {
        "product_id": "ff-rug-012",
        "name": "Terra Hand-Knotted Wool Rug",
        "category": "Living Room",
        "price": 410.00,
        "original_price": 490.00,
        "material": "100% New Zealand Wool",
        "color": "Oatmeal & Ochre",
        "dimensions": "200 cm × 300 cm",
        "stock": 19,
        "rating": 4.7,
        "reviews_count": 63,
        "badge": "Eco Craft",
        "svg_type": "rug",
        "image_url": "",
        "description": (
            "Artisan-loomed low-pile wool rug featuring subtle geometric relief lines "
            "that bring warmth and acoustic softness to hardwood floors."
        ),
    },
]


# ---------------------------------------------------------------------------
# Utility Helpers (Decimal <-> Float Serialization)
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def to_decimal(value: Any) -> Decimal:
    return Decimal(str(round(float(value), 2)))


def normalize_numbers(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values to Python int/float for Jinja & JSON."""
    if isinstance(obj, list):
        return [normalize_numbers(item) for item in obj]
    if isinstance(obj, dict):
        return {k: normalize_numbers(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def to_dynamodb_item(obj: Any) -> Any:
    """Recursively convert Python floats to Decimal for DynamoDB writes."""
    if isinstance(obj, list):
        return [to_dynamodb_item(item) for item in obj]
    if isinstance(obj, dict):
        return {k: to_dynamodb_item(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return Decimal(str(obj))
    return obj


# ---------------------------------------------------------------------------
# AWS / Local Storage Backend Manager
# ---------------------------------------------------------------------------
class CloudStore:
    """
    Unified data & notification layer supporting Amazon DynamoDB + Amazon SNS
    via Boto3, with seamless fallback to local_db.json for offline development.
    """

    def __init__(self) -> None:
        self.mode = "local"
        self.init_error: str | None = None
        self.dynamodb = None
        self.dynamodb_client = None
        self.sns_client = None
        self.sts_client = None
        self._init_backend()

    def _init_backend(self) -> None:
        if STORAGE_MODE_PREF == "local":
            self.mode = "local"
            self._ensure_local_db()
            return

        try:
            session_aws = boto3.Session(region_name=AWS_REGION)
            self.sts_client = session_aws.client("sts")
            # Verify IAM credentials (EC2 Role, env vars, or ~/.aws/credentials)
            self.sts_client.get_caller_identity()

            self.dynamodb = session_aws.resource("dynamodb")
            self.dynamodb_client = session_aws.client("dynamodb")
            self.sns_client = session_aws.client("sns")

            # Verify required DynamoDB tables exist
            for tbl in (
                USERS_TABLE_NAME,
                PRODUCTS_TABLE_NAME,
                CART_TABLE_NAME,
                ORDERS_TABLE_NAME,
            ):
                self.dynamodb_client.describe_table(TableName=tbl)

            self.mode = "aws"
            self.init_error = None
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            if STORAGE_MODE_PREF == "aws":
                self.mode = "aws_error"
                self.init_error = str(exc)
            else:
                self.mode = "local"
                self.init_error = str(exc)
                self._ensure_local_db()

    def _ensure_local_db(self) -> None:
        if LOCAL_DB_PATH.exists():
            return
        now = utc_now_iso()
        seeded_products = []
        for item in SEED_PRODUCTS:
            copy_item = dict(item)
            copy_item["created_at"] = now
            seeded_products.append(copy_item)

        initial_data = {
            "users": [
                {
                    "user_id": "usr_demo_customer",
                    "full_name": "Alex Morgan",
                    "email": "alex@furnishfusion.com",
                    "phone": "+1-555-0142",
                    "password_hash": generate_password_hash("Furnish123!"),
                    "role": "customer",
                    "created_at": now,
                },
                {
                    "user_id": "usr_demo_admin",
                    "full_name": "Maya Lin (Admin)",
                    "email": "admin@furnishfusion.com",
                    "phone": "+1-555-0199",
                    "password_hash": generate_password_hash("Admin123!"),
                    "role": "admin",
                    "created_at": now,
                },
            ],
            "products": seeded_products,
            "cart": [],
            "orders": [],
            "sns_logs": [],
        }
        LOCAL_DB_PATH.write_text(json.dumps(initial_data, indent=2), encoding="utf-8")

    def _read_local(self) -> dict[str, Any]:
        self._ensure_local_db()
        return json.loads(LOCAL_DB_PATH.read_text(encoding="utf-8"))

    def _write_local(self, data: dict[str, Any]) -> None:
        LOCAL_DB_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")

    # ---- Users ----
    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        email_clean = email.strip().lower()
        if self.mode == "aws":
            table = self.dynamodb.Table(USERS_TABLE_NAME)
            resp = table.query(
                IndexName="EmailIndex",
                KeyConditionExpression=Key("email").eq(email_clean),
            )
            items = resp.get("Items", [])
            return normalize_numbers(items[0]) if items else None

        db = self._read_local()
        for user in db["users"]:
            if user["email"].lower() == email_clean:
                return user
        return None

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            table = self.dynamodb.Table(USERS_TABLE_NAME)
            resp = table.get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return normalize_numbers(item) if item else None

        db = self._read_local()
        for user in db["users"]:
            if user["user_id"] == user_id:
                return user
        return None

    def create_user(
        self, full_name: str, email: str, phone: str, password: str, role: str = "customer"
    ) -> dict[str, Any]:
        user = {
            "user_id": f"usr_{uuid.uuid4().hex[:10]}",
            "full_name": full_name.strip(),
            "email": email.strip().lower(),
            "phone": phone.strip(),
            "password_hash": generate_password_hash(password),
            "role": role,
            "created_at": utc_now_iso(),
        }
        if self.mode == "aws":
            table = self.dynamodb.Table(USERS_TABLE_NAME)
            table.put_item(Item=to_dynamodb_item(user))
            return user

        db = self._read_local()
        db["users"].append(user)
        self._write_local(db)
        return user

    # ---- Products ----
    def list_products(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            items = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [normalize_numbers(p) for p in items]

        db = self._read_local()
        return db["products"]

    def get_product(self, product_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            resp = table.get_item(Key={"product_id": product_id})
            item = resp.get("Item")
            return normalize_numbers(item) if item else None

        db = self._read_local()
        for product in db["products"]:
            if product["product_id"] == product_id:
                return product
        return None

    def save_product(self, product: dict[str, Any]) -> dict[str, Any]:
        if not product.get("product_id"):
            product["product_id"] = f"ff-{uuid.uuid4().hex[:8]}"
        if not product.get("created_at"):
            product["created_at"] = utc_now_iso()

        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            table.put_item(Item=to_dynamodb_item(product))
            return product

        db = self._read_local()
        existing_idx = next(
            (i for i, p in enumerate(db["products"]) if p["product_id"] == product["product_id"]),
            None,
        )
        if existing_idx is not None:
            db["products"][existing_idx] = product
        else:
            db["products"].insert(0, product)
        self._write_local(db)
        return product

    def update_product_stock_and_price(
        self, product_id: str, new_price: float, new_stock: int
    ) -> bool:
        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            table.update_item(
                Key={"product_id": product_id},
                UpdateExpression="SET price = :p, stock = :s",
                ExpressionAttributeValues={
                    ":p": to_decimal(new_price),
                    ":s": int(new_stock),
                },
            )
            return True

        db = self._read_local()
        for product in db["products"]:
            if product["product_id"] == product_id:
                product["price"] = round(float(new_price), 2)
                product["stock"] = max(0, int(new_stock))
                self._write_local(db)
                return True
        return False

    def delete_product(self, product_id: str) -> bool:
        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            table.delete_item(Key={"product_id": product_id})
            return True

        db = self._read_local()
        before = len(db["products"])
        db["products"] = [p for p in db["products"] if p["product_id"] != product_id]
        self._write_local(db)
        return len(db["products"]) < before

    def decrement_stock(self, product_id: str, quantity: int) -> None:
        if self.mode == "aws":
            table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            table.update_item(
                Key={"product_id": product_id},
                UpdateExpression="SET stock = stock - :q",
                ConditionExpression="stock >= :q",
                ExpressionAttributeValues={":q": int(quantity)},
            )
            return

        db = self._read_local()
        for product in db["products"]:
            if product["product_id"] == product_id:
                product["stock"] = max(0, int(product.get("stock", 0)) - int(quantity))
                break
        self._write_local(db)

    # ---- Cart ----
    def get_cart_rows(self, user_id: str) -> list[dict[str, Any]]:
        if self.mode == "aws":
            table = self.dynamodb.Table(CART_TABLE_NAME)
            resp = table.query(KeyConditionExpression=Key("user_id").eq(user_id))
            return [normalize_numbers(r) for r in resp.get("Items", [])]

        db = self._read_local()
        return [row for row in db["cart"] if row["user_id"] == user_id]

    def set_cart_item(self, user_id: str, product_id: str, quantity: int) -> None:
        if quantity <= 0:
            self.remove_cart_item(user_id, product_id)
            return

        row = {
            "user_id": user_id,
            "product_id": product_id,
            "quantity": int(quantity),
            "updated_at": utc_now_iso(),
        }
        if self.mode == "aws":
            table = self.dynamodb.Table(CART_TABLE_NAME)
            table.put_item(Item=to_dynamodb_item(row))
            return

        db = self._read_local()
        for existing in db["cart"]:
            if existing["user_id"] == user_id and existing["product_id"] == product_id:
                existing["quantity"] = int(quantity)
                existing["updated_at"] = row["updated_at"]
                self._write_local(db)
                return
        db["cart"].append(row)
        self._write_local(db)

    def remove_cart_item(self, user_id: str, product_id: str) -> None:
        if self.mode == "aws":
            table = self.dynamodb.Table(CART_TABLE_NAME)
            table.delete_item(Key={"user_id": user_id, "product_id": product_id})
            return

        db = self._read_local()
        db["cart"] = [
            r
            for r in db["cart"]
            if not (r["user_id"] == user_id and r["product_id"] == product_id)
        ]
        self._write_local(db)

    def clear_cart(self, user_id: str) -> None:
        if self.mode == "aws":
            table = self.dynamodb.Table(CART_TABLE_NAME)
            rows = self.get_cart_rows(user_id)
            with table.batch_writer() as batch:
                for row in rows:
                    batch.delete_item(
                        Key={"user_id": user_id, "product_id": row["product_id"]}
                    )
            return

        db = self._read_local()
        db["cart"] = [r for r in db["cart"] if r["user_id"] != user_id]
        self._write_local(db)

    # ---- Orders ----
    def create_order(self, order: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            table = self.dynamodb.Table(ORDERS_TABLE_NAME)
            table.put_item(Item=to_dynamodb_item(order))
            return order

        db = self._read_local()
        db["orders"].insert(0, order)
        self._write_local(db)
        return order

    def get_orders_by_user(self, user_id: str) -> list[dict[str, Any]]:
        if self.mode == "aws":
            table = self.dynamodb.Table(ORDERS_TABLE_NAME)
            resp = table.query(
                IndexName="UserOrdersIndex",
                KeyConditionExpression=Key("user_id").eq(user_id),
                ScanIndexForward=False,
            )
            return [normalize_numbers(o) for o in resp.get("Items", [])]

        db = self._read_local()
        orders = [o for o in db["orders"] if o["user_id"] == user_id]
        return sorted(orders, key=lambda o: o.get("created_at", ""), reverse=True)

    def list_all_orders(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            table = self.dynamodb.Table(ORDERS_TABLE_NAME)
            resp = table.scan()
            items = [normalize_numbers(o) for o in resp.get("Items", [])]
            return sorted(items, key=lambda o: o.get("created_at", ""), reverse=True)

        db = self._read_local()
        return sorted(db["orders"], key=lambda o: o.get("created_at", ""), reverse=True)

    def update_order_status(self, order_id: str, new_status: str) -> bool:
        if self.mode == "aws":
            table = self.dynamodb.Table(ORDERS_TABLE_NAME)
            table.update_item(
                Key={"order_id": order_id},
                UpdateExpression="SET #st = :s",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":s": new_status},
            )
            return True

        db = self._read_local()
        for order in db["orders"]:
            if order["order_id"] == order_id:
                order["status"] = new_status
                self._write_local(db)
                return True
        return False

    # ---- Amazon SNS Notifications ----
    def publish_order_sns(self, order: dict[str, Any]) -> dict[str, Any]:
        """Publish an automated purchase confirmation via Amazon SNS."""
        items_summary = "\n".join(
            f"  - {item['name']} × {item['quantity']} (${item['line_total']:.2f})"
            for item in order["items"]
        )
        subject = f"FurnishFusion Order Confirmed: {order['order_id']}"
        message = (
            f"Thank you for shopping with FurnishFusion, {order['customer_name']}!\n\n"
            f"Order ID: {order['order_id']}\n"
            f"Placed At: {order['created_at']}\n"
            f"Delivery Option: {order['delivery_option']}\n"
            f"Shipping To: {order['shipping_address']}\n\n"
            f"Items Ordered:\n{items_summary}\n\n"
            f"Subtotal: ${order['subtotal']:.2f}\n"
            f"Discount: -${order['discount']:.2f}\n"
            f"Shipping: ${order['shipping_cost']:.2f}\n"
            f"Tax: ${order['tax']:.2f}\n"
            f"Total Charged: ${order['total']:.2f}\n\n"
            f"We will notify you when your furniture leaves our studio."
        )

        if self.mode == "aws" and self.sns_client and SNS_TOPIC_ARN:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "order_id": {"DataType": "String", "StringValue": order["order_id"]},
                        "customer_email": {
                            "DataType": "String",
                            "StringValue": order["customer_email"],
                        },
                    },
                )
                return {
                    "delivered": True,
                    "provider": "Amazon SNS",
                    "message_id": resp.get("MessageId", ""),
                }
            except (ClientError, BotoCoreError) as exc:
                return {
                    "delivered": False,
                    "provider": "Amazon SNS (Error)",
                    "message_id": f"SNS-ERR-{uuid.uuid4().hex[:6]}",
                    "error": str(exc),
                }

        # Local simulation record so offline testing still verifies notification payloads
        simulated_id = f"LOCAL-SNS-{uuid.uuid4().hex[:8].upper()}"
        if self.mode == "local":
            db = self._read_local()
            db.setdefault("sns_logs", []).insert(
                0,
                {
                    "message_id": simulated_id,
                    "topic_arn": SNS_TOPIC_ARN or "local-demo-topic",
                    "subject": subject,
                    "message": message,
                    "timestamp": utc_now_iso(),
                },
            )
            self._write_local(db)
        return {
            "delivered": True,
            "provider": "Local SNS Simulator",
            "message_id": simulated_id,
        }

    def seed_products_into_store(self) -> int:
        now = utc_now_iso()
        count = 0
        for item in SEED_PRODUCTS:
            copy_item = dict(item)
            copy_item["created_at"] = now
            self.save_product(copy_item)
            count += 1
        # Also ensure demo users exist if missing
        if not self.get_user_by_email("alex@furnishfusion.com"):
            self.create_user(
                "Alex Morgan", "alex@furnishfusion.com", "+1-555-0142", "Furnish123!", "customer"
            )
        if not self.get_user_by_email("admin@furnishfusion.com"):
            self.create_user(
                "Maya Lin (Admin)",
                "admin@furnishfusion.com",
                "+1-555-0199",
                "Admin123!",
                "admin",
            )
        return count

    def get_aws_diagnostics(self) -> dict[str, Any]:
        info: dict[str, Any] = {
            "mode": self.mode,
            "region": AWS_REGION,
            "sns_topic_arn": SNS_TOPIC_ARN or "Not configured",
            "iam_identity": "Local Demo Mode (No IAM role active)",
            "tables": {},
            "sns_status": "Simulated locally" if self.mode == "local" else "Unknown",
            "init_error": self.init_error,
        }
        if self.mode == "aws" and self.sts_client:
            try:
                ident = self.sts_client.get_caller_identity()
                info["iam_identity"] = ident.get("Arn", "Authenticated")
            except Exception as exc:
                info["iam_identity"] = f"Error: {exc}"

            for tbl in (
                USERS_TABLE_NAME,
                PRODUCTS_TABLE_NAME,
                CART_TABLE_NAME,
                ORDERS_TABLE_NAME,
            ):
                try:
                    desc = self.dynamodb_client.describe_table(TableName=tbl)
                    info["tables"][tbl] = desc["Table"]["TableStatus"]
                except Exception as exc:
                    info["tables"][tbl] = f"Unavailable ({exc})"

            if SNS_TOPIC_ARN and self.sns_client:
                try:
                    self.sns_client.get_topic_attributes(TopicArn=SNS_TOPIC_ARN)
                    info["sns_status"] = "Connected"
                except Exception as exc:
                    info["sns_status"] = f"Error ({exc})"
            else:
                info["sns_status"] = "SNS_TOPIC_ARN not set"
        else:
            for tbl in (
                USERS_TABLE_NAME,
                PRODUCTS_TABLE_NAME,
                CART_TABLE_NAME,
                ORDERS_TABLE_NAME,
            ):
                info["tables"][tbl] = "Local JSON Fallback"
        return info


store = CloudStore()


# ---------------------------------------------------------------------------
# Auth & Cart Helpers
# ---------------------------------------------------------------------------
def current_user() -> dict[str, Any] | None:
    user_id = session.get("user_id")
    if not user_id:
        return None
    return store.get_user_by_id(user_id)


def login_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please sign in to continue.", "info")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def get_active_cart_items() -> list[dict[str, Any]]:
    """Return enriched cart items with product details & line totals."""
    user_id = session.get("user_id")
    if user_id:
        raw_rows = store.get_cart_rows(user_id)
        qty_map = {r["product_id"]: int(r["quantity"]) for r in raw_rows}
    else:
        qty_map = {
            pid: int(qty) for pid, qty in session.get("guest_cart", {}).items() if int(qty) > 0
        }

    items: list[dict[str, Any]] = []
    for product_id, qty in qty_map.items():
        product = store.get_product(product_id)
        if not product:
            continue
        price = float(product["price"])
        line_total = round(price * qty, 2)
        items.append(
            {
                "product": product,
                "quantity": qty,
                "line_total": line_total,
            }
        )
    return items


def merge_guest_cart(user_id: str) -> None:
    guest_cart = session.pop("guest_cart", {})
    if not guest_cart:
        return
    existing = {r["product_id"]: int(r["quantity"]) for r in store.get_cart_rows(user_id)}
    for product_id, qty in guest_cart.items():
        merged_qty = existing.get(product_id, 0) + int(qty)
        store.set_cart_item(user_id, product_id, merged_qty)


def compute_cart_totals(
    items: list[dict[str, Any]], promo_code: str = "", delivery_option: str = "standard"
) -> dict[str, Any]:
    subtotal = round(sum(i["line_total"] for i in items), 2)
    promo_clean = promo_code.strip().upper()
    discount_rate = PROMO_CODES.get(promo_clean, 0.0)
    discount = round(subtotal * discount_rate, 2)

    if subtotal == 0:
        shipping_cost = 0.0
    elif delivery_option == "white_glove":
        shipping_cost = 89.0
    elif subtotal >= 500:
        shipping_cost = 0.0
    else:
        shipping_cost = 49.0

    taxable = max(0.0, subtotal - discount)
    tax = round(taxable * 0.08, 2)
    total = round(taxable + shipping_cost + tax, 2)
    return {
        "subtotal": subtotal,
        "promo_code": promo_clean if discount_rate > 0 else "",
        "discount": discount,
        "shipping_cost": shipping_cost,
        "tax": tax,
        "total": total,
    }


@app.context_processor
def inject_globals():
    user = current_user()
    cart_items = get_active_cart_items()
    cart_count = sum(i["quantity"] for i in cart_items)
    return {
        "current_user": user,
        "cart_count": cart_count,
        "storage_mode": store.mode,
        "aws_region": AWS_REGION,
        "categories": CATEGORIES,
        "s3_base_url": S3_ASSET_BASE_URL,
    }


# ---------------------------------------------------------------------------
# Public Storefront & Catalog Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    all_products = store.list_products()

    query = request.args.get("q", "").strip().lower()
    category = request.args.get("category", "All").strip()
    material = request.args.get("material", "All").strip()
    max_price_raw = request.args.get("max_price", "").strip()
    in_stock_only = request.args.get("in_stock") == "1"
    sort_by = request.args.get("sort", "featured").strip()

    filtered = list(all_products)

    if category and category != "All":
        filtered = [p for p in filtered if p.get("category") == category]

    if material and material != "All":
        filtered = [
            p for p in filtered if material.lower() in str(p.get("material", "")).lower()
        ]

    if query:
        filtered = [
            p
            for p in filtered
            if query in p.get("name", "").lower()
            or query in p.get("description", "").lower()
            or query in p.get("material", "").lower()
            or query in p.get("category", "").lower()
        ]

    if max_price_raw:
        try:
            max_price = float(max_price_raw)
            filtered = [p for p in filtered if float(p.get("price", 0)) <= max_price]
        except ValueError:
            pass

    if in_stock_only:
        filtered = [p for p in filtered if int(p.get("stock", 0)) > 0]

    if sort_by == "price_asc":
        filtered.sort(key=lambda p: float(p.get("price", 0)))
    elif sort_by == "price_desc":
        filtered.sort(key=lambda p: float(p.get("price", 0)), reverse=True)
    elif sort_by == "rating":
        filtered.sort(key=lambda p: float(p.get("rating", 0)), reverse=True)

    materials = sorted(
        {
            part.strip()
            for p in all_products
            for part in str(p.get("material", "")).split("&")
            if part.strip()
        }
    )

    return render_template(
        "index.html",
        products=filtered,
        total_catalog=len(all_products),
        materials=materials,
        active_filters={
            "q": request.args.get("q", ""),
            "category": category,
            "material": material,
            "max_price": max_price_raw,
            "in_stock": in_stock_only,
            "sort": sort_by,
        },
    )


@app.route("/product/<product_id>")
def product_detail(product_id: str):
    product = store.get_product(product_id)
    if not product:
        flash("Furniture item not found.", "error")
        return redirect(url_for("index"))

    related = [
        p
        for p in store.list_products()
        if p["product_id"] != product_id and p.get("category") == product.get("category")
    ][:3]
    return render_template("product_detail.html", product=product, related=related)


# ---------------------------------------------------------------------------
# Authentication Routes
# ---------------------------------------------------------------------------
@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")

        if not full_name or not email or len(password) < 6:
            flash("Please provide a valid name, email, and password (min 6 characters).", "error")
            return render_template("register.html")

        if store.get_user_by_email(email):
            flash("An account with that email already exists. Please sign in.", "error")
            return redirect(url_for("login"))

        user = store.create_user(full_name, email, phone, password)
        session["user_id"] = user["user_id"]
        merge_guest_cart(user["user_id"])
        flash(f"Welcome to FurnishFusion, {user['full_name']}!", "success")
        return redirect(url_for("index"))

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        next_url = request.args.get("next") or url_for("index")

        user = store.get_user_by_email(email)
        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password.", "error")
            return render_template("login.html")

        session["user_id"] = user["user_id"]
        merge_guest_cart(user["user_id"])
        flash(f"Welcome back, {user['full_name']}!", "success")
        return redirect(next_url)

    return render_template("login.html")


@app.route("/logout")
def logout():
    session.pop("user_id", None)
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Cart Routes & JSON APIs
# ---------------------------------------------------------------------------
@app.route("/cart")
def cart():
    items = get_active_cart_items()
    promo = session.get("promo_code", "")
    totals = compute_cart_totals(items, promo_code=promo)
    return render_template("cart.html", cart_items=items, totals=totals)


@app.route("/api/cart/add", methods=["POST"])
def api_cart_add():
    data = request.get_json(silent=True) or request.form
    product_id = str(data.get("product_id", "")).strip()
    try:
        qty = max(1, int(data.get("quantity", 1)))
    except (ValueError, TypeError):
        qty = 1

    product = store.get_product(product_id)
    if not product:
        return jsonify({"ok": False, "error": "Product not found"}), 404
    if int(product.get("stock", 0)) < 1:
        return jsonify({"ok": False, "error": "This item is currently out of stock"}), 400

    user_id = session.get("user_id")
    if user_id:
        rows = store.get_cart_rows(user_id)
        existing_qty = next(
            (int(r["quantity"]) for r in rows if r["product_id"] == product_id), 0
        )
        new_qty = min(int(product["stock"]), existing_qty + qty)
        store.set_cart_item(user_id, product_id, new_qty)
    else:
        guest_cart = session.get("guest_cart", {})
        existing_qty = int(guest_cart.get(product_id, 0))
        guest_cart[product_id] = min(int(product["stock"]), existing_qty + qty)
        session["guest_cart"] = guest_cart
        session.modified = True

    cart_items = get_active_cart_items()
    cart_count = sum(i["quantity"] for i in cart_items)
    return jsonify(
        {
            "ok": True,
            "message": f"Added {product['name']} to cart",
            "cart_count": cart_count,
        }
    )


@app.route("/api/cart/update", methods=["POST"])
def api_cart_update():
    data = request.get_json(silent=True) or request.form
    product_id = str(data.get("product_id", "")).strip()
    try:
        qty = int(data.get("quantity", 0))
    except (ValueError, TypeError):
        qty = 0

    product = store.get_product(product_id)
    if product and qty > int(product.get("stock", 0)):
        qty = int(product["stock"])

    user_id = session.get("user_id")
    if user_id:
        if qty <= 0:
            store.remove_cart_item(user_id, product_id)
        else:
            store.set_cart_item(user_id, product_id, qty)
    else:
        guest_cart = session.get("guest_cart", {})
        if qty <= 0:
            guest_cart.pop(product_id, None)
        else:
            guest_cart[product_id] = qty
        session["guest_cart"] = guest_cart
        session.modified = True

    items = get_active_cart_items()
    totals = compute_cart_totals(items, promo_code=session.get("promo_code", ""))
    return jsonify(
        {
            "ok": True,
            "cart_count": sum(i["quantity"] for i in items),
            "totals": totals,
        }
    )


@app.route("/api/cart/promo", methods=["POST"])
def api_cart_promo():
    data = request.get_json(silent=True) or request.form
    code = str(data.get("promo_code", "")).strip().upper()
    if code and code not in PROMO_CODES:
        return jsonify({"ok": False, "error": "Invalid promo code. Try FUSION10."}), 400
    session["promo_code"] = code
    items = get_active_cart_items()
    totals = compute_cart_totals(items, promo_code=code)
    return jsonify({"ok": True, "totals": totals})


# ---------------------------------------------------------------------------
# Checkout, Orders & Amazon SNS Purchase Confirmation
# ---------------------------------------------------------------------------
@app.route("/checkout", methods=["GET", "POST"])
@login_required
def checkout():
    user = current_user()
    items = get_active_cart_items()
    if not items:
        flash("Your cart is empty. Browse our collections to add furniture.", "info")
        return redirect(url_for("index"))

    promo_code = session.get("promo_code", "")
    delivery_option = request.form.get("delivery_option", "standard")
    totals = compute_cart_totals(items, promo_code=promo_code, delivery_option=delivery_option)

    if request.method == "POST":
        full_name = request.form.get("full_name", user["full_name"]).strip()
        email = request.form.get("email", user["email"]).strip()
        phone = request.form.get("phone", user.get("phone", "")).strip()
        street = request.form.get("street", "").strip()
        city = request.form.get("city", "").strip()
        state = request.form.get("state", "").strip()
        postal_code = request.form.get("postal_code", "").strip()

        if not all([full_name, email, street, city, state, postal_code]):
            flash("Please complete all required shipping address fields.", "error")
            return render_template("checkout.html", cart_items=items, totals=totals, user=user)

        # Verify stock before committing order
        for entry in items:
            prod = store.get_product(entry["product"]["product_id"])
            if not prod or int(prod.get("stock", 0)) < entry["quantity"]:
                flash(
                    f"Insufficient stock for {entry['product']['name']}. Please adjust quantity.",
                    "error",
                )
                return redirect(url_for("cart"))

        order_id = f"ORD-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:5].upper()}"
        shipping_address = f"{street}, {city}, {state} {postal_code}"
        order_items = [
            {
                "product_id": entry["product"]["product_id"],
                "name": entry["product"]["name"],
                "category": entry["product"]["category"],
                "unit_price": float(entry["product"]["price"]),
                "quantity": entry["quantity"],
                "line_total": entry["line_total"],
            }
            for entry in items
        ]

        order_record = {
            "order_id": order_id,
            "user_id": user["user_id"],
            "customer_name": full_name,
            "customer_email": email,
            "customer_phone": phone,
            "shipping_address": shipping_address,
            "delivery_option": (
                "White-Glove Assembly" if delivery_option == "white_glove" else "Standard Freight"
            ),
            "items": order_items,
            "subtotal": totals["subtotal"],
            "discount": totals["discount"],
            "shipping_cost": totals["shipping_cost"],
            "tax": totals["tax"],
            "total": totals["total"],
            "promo_code": totals["promo_code"],
            "status": "Confirmed",
            "sns_message_id": "",
            "sns_provider": "",
            "created_at": utc_now_iso(),
        }

        # Deduct stock & trigger Amazon SNS confirmation
        for entry in items:
            store.decrement_stock(entry["product"]["product_id"], entry["quantity"])

        sns_result = store.publish_order_sns(order_record)
        order_record["sns_message_id"] = sns_result.get("message_id", "")
        order_record["sns_provider"] = sns_result.get("provider", "")

        store.create_order(order_record)
        store.clear_cart(user["user_id"])
        session.pop("promo_code", None)

        flash(
            f"Order {order_id} placed! Confirmation dispatched via {order_record['sns_provider']} "
            f"(Receipt ID: {order_record['sns_message_id']}).",
            "success",
        )
        return redirect(url_for("orders"))

    return render_template("checkout.html", cart_items=items, totals=totals, user=user)


@app.route("/orders")
@login_required
def orders():
    user = current_user()
    user_orders = store.get_orders_by_user(user["user_id"])
    return render_template("orders.html", orders=user_orders)


# ---------------------------------------------------------------------------
# Collection / Inventory Management & AWS Diagnostics Console
# ---------------------------------------------------------------------------
@app.route("/admin", methods=["GET", "POST"])
@login_required
def admin_console():
    user = current_user()
    if request.method == "POST":
        action = request.form.get("action", "")

        if action == "add_product":
            try:
                price = float(request.form.get("price", 0))
                original_price = float(request.form.get("original_price") or price)
                stock = int(request.form.get("stock", 1))
            except ValueError:
                flash("Price and stock must be valid numbers.", "error")
                return redirect(url_for("admin_console"))

            new_product = {
                "product_id": f"ff-{uuid.uuid4().hex[:7]}",
                "name": request.form.get("name", "").strip(),
                "category": request.form.get("category", "Living Room").strip(),
                "price": round(price, 2),
                "original_price": round(original_price, 2),
                "material": request.form.get("material", "Solid Oak").strip(),
                "color": request.form.get("color", "Natural").strip(),
                "dimensions": request.form.get("dimensions", "120 cm × 60 cm × 75 cm").strip(),
                "stock": max(0, stock),
                "rating": 5.0,
                "reviews_count": 1,
                "badge": request.form.get("badge", "New Arrival").strip(),
                "svg_type": request.form.get("svg_type", "sofa").strip(),
                "image_url": request.form.get("image_url", "").strip(),
                "description": request.form.get("description", "").strip(),
                "created_at": utc_now_iso(),
            }
            if not new_product["name"] or price <= 0:
                flash("Product name and positive price are required.", "error")
            else:
                store.save_product(new_product)
                flash(f"Added '{new_product['name']}' to collection.", "success")
            return redirect(url_for("admin_console"))

        if action == "update_inventory":
            product_id = request.form.get("product_id", "").strip()
            try:
                new_price = float(request.form.get("price", 0))
                new_stock = int(request.form.get("stock", 0))
                store.update_product_stock_and_price(product_id, new_price, new_stock)
                flash("Inventory updated.", "success")
            except ValueError:
                flash("Invalid price or stock value.", "error")
            return redirect(url_for("admin_console"))

        if action == "delete_product":
            product_id = request.form.get("product_id", "").strip()
            store.delete_product(product_id)
            flash("Product removed from catalog.", "info")
            return redirect(url_for("admin_console"))

        if action == "update_order_status":
            order_id = request.form.get("order_id", "").strip()
            new_status = request.form.get("status", "Confirmed").strip()
            store.update_order_status(order_id, new_status)
            flash(f"Order {order_id} status updated to {new_status}.", "success")
            return redirect(url_for("admin_console"))

    products = store.list_products()
    all_orders = store.list_all_orders()
    aws_diag = store.get_aws_diagnostics()
    return render_template(
        "admin.html",
        products=products,
        all_orders=all_orders,
        aws_diag=aws_diag,
        user=user,
    )


@app.route("/api/aws/seed", methods=["POST"])
@login_required
def api_aws_seed():
    count = store.seed_products_into_store()
    return jsonify(
        {
            "ok": True,
            "message": f"Seeded {count} furniture products into {store.mode.upper()} storage.",
        }
    )


@app.route("/api/aws/test-sns", methods=["POST"])
@login_required
def api_aws_test_sns():
    user = current_user()
    sample_order = {
        "order_id": f"TEST-{uuid.uuid4().hex[:6].upper()}",
        "customer_name": user["full_name"],
        "customer_email": user["email"],
        "delivery_option": "Standard Freight",
        "shipping_address": "100 Cloud Way, Seattle, WA 98101",
        "items": [{"name": "Nordic Haven 3-Seater Sofa", "quantity": 1, "line_total": 1299.00}],
        "subtotal": 1299.00,
        "discount": 0.00,
        "shipping_cost": 0.00,
        "tax": 103.92,
        "total": 1402.92,
        "created_at": utc_now_iso(),
    }
    res = store.publish_order_sns(sample_order)
    return jsonify({"ok": True, "sns": res})


# ---------------------------------------------------------------------------
# EC2 / Elastic Load Balancer Health Check
# ---------------------------------------------------------------------------
@app.route("/health")
def health_check():
    return (
        jsonify(
            {
                "status": "healthy",
                "service": "FurnishFusion",
                "storage_mode": store.mode,
                "region": AWS_REGION,
                "timestamp": utc_now_iso(),
            }
        ),
        200,
    )


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    if "--seed-aws" in sys.argv:
        seeded = store.seed_products_into_store()
        print(f"[FurnishFusion] Seeded {seeded} products into mode='{store.mode}'.")
        sys.exit(0)

    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "true").lower() == "true"
    print(f"[FurnishFusion] Starting server on http://0.0.0.0:{port} (mode={store.mode})")
    app.run(host="0.0.0.0", port=port, debug=debug)
