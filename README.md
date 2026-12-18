# FurnishFusion — Cloud-Native Furniture Marketplace

## 1. Project Overview

**FurnishFusion** is a modern, responsive web-based furniture marketplace built with **Python Flask**, **HTML5/CSS3/JavaScript**, and **AWS Cloud Services** using **Boto3**. It provides an intuitive storefront for browsing curated furniture collections, filtering by category, material, price, and availability, managing shopping carts, completing orders, managing collections/inventory, and delivering automated purchase confirmations.

In production on AWS, FurnishFusion runs on **Amazon EC2** instances managed by an **Auto Scaling Group (ASG)** behind an **Elastic Load Balancer (ELB / ALB)**, uses **Amazon DynamoDB** for low-latency NoSQL persistence, **Amazon SNS** for automated order confirmation alerts, **AWS IAM** roles for credential-free, least-privilege access control, and supports **Amazon S3** (static asset hosting) and **AWS Lambda + Amazon SES** (transactional HTML email receipts triggered by SNS/order events).

---

## 2. Problem Statement

Traditional furniture e-commerce platforms face three recurring bottlenecks:
1. **Traffic Spikes:** Seasonal sales and flash promotions overwhelm single-server deployments, causing slow page loads and dropped checkouts.
2. **Uncoordinated Inventory & Cart State:** Relational lock contention or in-memory sessions fail when horizontal scaling adds or removes application servers.
3. **Delayed Purchase Confirmations:** Synchronous or fragile notification pipelines leave buyers waiting for order confirmations, eroding customer trust.

**Solution:** FurnishFusion decouples session/application state into **Amazon DynamoDB**, scales stateless **Flask** application servers across **EC2 Auto Scaling** behind an **Elastic Load Balancer**, enforces least-privilege access via **AWS IAM**, and dispatches real-time purchase notifications through **Amazon SNS** (which can also fan out to **AWS Lambda** and **Amazon SES**).

---

## 3. Cloud Architecture

```text
                       ┌──────────────────────────┐
                       │   End Users (Browser)    │
                       └────────────┬─────────────┘
                                    │ HTTPS / HTTP
                                    ▼
                       ┌──────────────────────────┐
                       │ Elastic Load Balancer    │
                       │ (Health Check: /health)  │
                       └────────────┬─────────────┘
                                    │
                ┌───────────────────┴───────────────────┐
                ▼                                       ▼
   ┌─────────────────────────┐             ┌─────────────────────────┐
   │  EC2 Instance (AZ-1)    │             │  EC2 Instance (AZ-2)    │
   │  Flask + Gunicorn       │             │  Flask + Gunicorn       │
   │  app.py + templates/    │             │  app.py + templates/    │
   │  [IAM Role Attached]    │             │  [IAM Role Attached]    │
   └────────────┬────────────┘             └────────────┬────────────┘
                │        Auto Scaling Group             │
                └───────────────────┬───────────────────┘
                                    │ Boto3 SDK (IAM Role)
          ┌─────────────────────────┼─────────────────────────┐
          ▼                         ▼                         ▼
┌───────────────────┐     ┌───────────────────┐     ┌───────────────────┐
│ Amazon DynamoDB   │     │   Amazon SNS      │     │    Amazon S3      │
│ • Users           │     │ Order Confirm     │     │ Product Images &  │
│ • Products        │     │ Topic             │     │ Media Assets      │
│ • Cart            │     └─────────┬─────────┘     └───────────────────┘
│ • Orders          │               │ Event Fan-Out
└───────────────────┘               ▼
                          ┌───────────────────┐
                          │ AWS Lambda + SES  │
                          │ HTML Email Receipt│
                          └───────────────────┘
```

---

## 4. Folder Structure

The project follows a strict, beginner-friendly layout with all HTML, CSS, and JavaScript inside `templates/` (no `static/` folder) and all backend logic inside `app.py`:

```text
FurnishFusion/
├── app.py                   # Complete Flask application & Boto3 AWS integration
├── requirements.txt         # Python dependencies (Flask, boto3, Werkzeug, etc.)
├── .env.example             # Sample environment configuration
├── README.md                # Project documentation & AWS deployment guide
└── templates/               # All HTML files with embedded CSS & JavaScript
    ├── base.html            # Shared layout, navigation, theme CSS, toast JS
    ├── index.html           # Storefront hero, live catalog filters, product grid
    ├── product_detail.html  # Furniture specifications, dimensions, add-to-cart
    ├── cart.html            # Cart management, quantity controls, promo codes
    ├── checkout.html        # Shipping form, order summary, SNS trigger
    ├── orders.html          # Order history, status tracker, SNS receipt IDs
    ├── login.html           # User authentication sign-in page
    ├── register.html        # Account registration with phone/email for alerts
    └── admin.html           # Collection inventory manager & AWS status console
```

---

## 5. DynamoDB Database Design

FurnishFusion uses **4 dedicated Amazon DynamoDB tables** designed for single-digit millisecond reads, atomic stock updates, and scalable user/order queries.

| # | Table Name | Partition Key (PK) | Sort Key (SK) | Global Secondary Index (GSI) | Purpose |
|---|------------|--------------------|---------------|------------------------------|---------|
| 1 | `FurnishFusion_Users` | `user_id` (String) | — | `EmailIndex`: PK `email` (String) | User accounts, hashed passwords, roles, phone/email |
| 2 | `FurnishFusion_Products` | `product_id` (String) | — | `CategoryIndex`: PK `category` (String) | Furniture catalog, pricing, dimensions, materials, stock |
| 3 | `FurnishFusion_Cart` | `user_id` (String) | `product_id` (String) | — | Persistent per-user shopping cart items & quantities |
| 4 | `FurnishFusion_Orders` | `order_id` (String) | — | `UserOrdersIndex`: PK `user_id` (String), SK `created_at` (String) | Order records, shipping details, SNS receipt ID, status |

### Detailed Table Schemas

#### 1. `FurnishFusion_Users`
- **Partition Key:** `user_id` (`S`) — UUID string (e.g., `usr_a1b2c3d4`)
- **GSI (`EmailIndex`):** Partition Key `email` (`S`), Projection: `ALL`
- **Attributes:** `user_id`, `full_name`, `email`, `phone`, `password_hash`, `role` (`customer` or `admin`), `created_at`

#### 2. `FurnishFusion_Products`
- **Partition Key:** `product_id` (`S`) — Slug/ID (e.g., `ff-sofa-001`)
- **GSI (`CategoryIndex`):** Partition Key `category` (`S`), Projection: `ALL`
- **Attributes:** `product_id`, `name`, `category`, `price` (Decimal), `original_price` (Decimal), `material`, `color`, `dimensions`, `stock` (Number), `rating` (Decimal), `reviews_count` (Number), `badge`, `description`, `svg_type`, `image_url`, `created_at`

#### 3. `FurnishFusion_Cart`
- **Partition Key:** `user_id` (`S`) — Links cart to authenticated user
- **Sort Key:** `product_id` (`S`) — Uniquely identifies each item in a user's cart
- **Attributes:** `user_id`, `product_id`, `quantity` (Number), `updated_at`

#### 4. `FurnishFusion_Orders`
- **Partition Key:** `order_id` (`S`) — Order identifier (e.g., `ORD-20261218-8F3A`)
- **GSI (`UserOrdersIndex`):** Partition Key `user_id` (`S`), Sort Key `created_at` (`S`), Projection: `ALL`
- **Attributes:** `order_id`, `user_id`, `customer_name`, `customer_email`, `customer_phone`, `shipping_address`, `delivery_option`, `items` (List of Maps), `subtotal`, `discount`, `shipping_cost`, `tax`, `total`, `promo_code`, `status`, `sns_message_id`, `created_at`

---

## 6. Manual Setup Instructions in AWS Console

### Step A: Create DynamoDB Tables Manually
1. Sign in to the **AWS Management Console** and open **Amazon DynamoDB** (`Services` → `DynamoDB`).
2. Select your target region (e.g., `us-east-1` — must match `AWS_REGION` in `.env`).
3. Click **Create table** for each of the four tables below (keep **On-demand** capacity mode for automatic scaling):

   **Table 1: `FurnishFusion_Users`**
   - Table name: `FurnishFusion_Users`
   - Partition key: `user_id` (Type: `String`)
   - Click **Create table**.
   - Open the created table → **Indexes** tab → **Create index**:
     - Partition key: `email` (`String`)
     - Index name: `EmailIndex`
     - Attribute projections: `All` → Click **Create index**.

   **Table 2: `FurnishFusion_Products`**
   - Table name: `FurnishFusion_Products`
   - Partition key: `product_id` (Type: `String`)
   - Click **Create table**.
   - Open the created table → **Indexes** tab → **Create index**:
     - Partition key: `category` (`String`)
     - Index name: `CategoryIndex`
     - Attribute projections: `All` → Click **Create index**.

   **Table 3: `FurnishFusion_Cart`**
   - Table name: `FurnishFusion_Cart`
   - Partition key: `user_id` (Type: `String`)
   - Sort key: `product_id` (Type: `String`)
   - Click **Create table**.

   **Table 4: `FurnishFusion_Orders`**
   - Table name: `FurnishFusion_Orders`
   - Partition key: `order_id` (Type: `String`)
   - Click **Create table**.
   - Open the created table → **Indexes** tab → **Create index**:
     - Partition key: `user_id` (`String`)
     - Sort key: `created_at` (`String`)
     - Index name: `UserOrdersIndex`
     - Attribute projections: `All` → Click **Create index**.

### Step B: Create Amazon SNS Topic for Purchase Confirmations
1. Open **Amazon SNS** in the AWS Console (`Services` → `Simple Notification Service`).
2. Click **Topics** → **Create topic**.
3. Choose **Standard** type.
4. Name: `FurnishFusion-Order-Confirmations`.
5. Click **Create topic** and copy the **Topic ARN** (e.g., `arn:aws:sns:us-east-1:123456789012:FurnishFusion-Order-Confirmations`).
6. Click **Create subscription**:
   - Protocol: **Email** (or **AWS Lambda** to forward to **Amazon SES**)
   - Endpoint: Your email address (or Lambda ARN)
   - Confirm the subscription by clicking the confirmation link in your inbox.
7. Set `SNS_TOPIC_ARN` in your `.env` or EC2 environment variables to the copied ARN.

### Step C: Create AWS IAM Role for EC2
Never hardcode AWS access keys on EC2 instances. Attach an IAM Role instead:
1. Open **AWS IAM** → **Policies** → **Create policy** → **JSON** tab:
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "FurnishFusionDynamoDBAccess",
         "Effect": "Allow",
         "Action": [
           "dynamodb:GetItem",
           "dynamodb:PutItem",
           "dynamodb:UpdateItem",
           "dynamodb:DeleteItem",
           "dynamodb:Scan",
           "dynamodb:Query",
           "dynamodb:DescribeTable"
         ],
         "Resource": [
           "arn:aws:dynamodb:*:*:table/FurnishFusion_*",
           "arn:aws:dynamodb:*:*:table/FurnishFusion_*/index/*"
         ]
       },
       {
         "Sid": "FurnishFusionSNSPublish",
         "Effect": "Allow",
         "Action": [
           "sns:Publish",
           "sns:GetTopicAttributes"
         ],
         "Resource": "arn:aws:sns:*:*:FurnishFusion-Order-Confirmations"
       }
     ]
   }
   ```
2. Name the policy `FurnishFusionEC2Policy` and save.
3. Go to **Roles** → **Create role** → Trusted entity: **AWS service** → Use case: **EC2**.
4. Attach `FurnishFusionEC2Policy` and name the role `FurnishFusion-EC2-Role`.

### Step D: Deploy on Amazon EC2 with Auto Scaling & ELB
1. **Launch EC2 Instance (Amazon Linux 2023 or Ubuntu 22.04/24.04):**
   - Attach IAM Instance Profile: `FurnishFusion-EC2-Role`.
   - Security Group inbound rules: Allow TCP `22` (SSH from your IP) and TCP `5000` (or `80`) from the Load Balancer security group.
2. **Install & Start FurnishFusion on EC2:**
   ```bash
   sudo dnf update -y && sudo dnf install -y python3 python3-pip git
   # Upload or clone the FurnishFusion folder, then:
   cd FurnishFusion
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt

   export STORAGE_MODE=aws
   export AWS_REGION=us-east-1
   export FLASK_SECRET_KEY=$(python3 -c "import secrets; print(secrets.token_hex(32))")
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:FurnishFusion-Order-Confirmations"

   # Seed sample furniture products into DynamoDB (once):
   python3 app.py --seed-aws

   # Run production WSGI server:
   gunicorn --bind 0.0.0.0:5000 --workers 3 app:app
   ```
3. **Configure Elastic Load Balancer (ALB) & Auto Scaling Group:**
   - Create an **Application Load Balancer** listening on HTTP `80` (or HTTPS `443` with ACM certificate).
   - Point the Target Group to port `5000` with health check path `/health` (returns HTTP `200`).
   - Create an **AMI** from your configured EC2 instance, create a **Launch Template** with `FurnishFusion-EC2-Role`, and attach an **Auto Scaling Group** (Min: 2, Desired: 2, Max: 6, target CPU utilization 65%).

---

## 7. Running Locally (No AWS Account Required for Testing)

FurnishFusion includes an automatic **Local Demo Mode** (`STORAGE_MODE=auto` or `local`) that mimics DynamoDB and SNS locally using `local_db.json` when AWS credentials/tables are not yet configured—making local testing instant.

```bash
cd FurnishFusion
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# macOS/Linux:
# source venv/bin/activate

pip install -r requirements.txt
python app.py
```

Open your browser at **http://127.0.0.1:5000**.

### Demo Accounts (Seeded Automatically)
- **Customer Account:** `alex@furnishfusion.com` / `Furnish123!`
- **Admin / Collection Manager:** `admin@furnishfusion.com` / `Admin123!`
- **Promo Code for Checkout:** `FUSION10` (10% off subtotal)

---

## 8. Key Routes & API Endpoints

| Route | Method | Description |
|-------|--------|-------------|
| `/` | `GET` | Storefront catalog with search, category, material, price, stock & sort filters |
| `/product/<product_id>` | `GET` | Product detail page with specifications & related items |
| `/register` | `GET, POST` | Create new user account (stored in `FurnishFusion_Users`) |
| `/login` | `GET, POST` | Authenticate user & initialize session |
| `/logout` | `GET` | Clear user session |
| `/cart` | `GET` | View shopping cart |
| `/api/cart/add` | `POST` | Add item to cart (`FurnishFusion_Cart`) |
| `/api/cart/update` | `POST` | Update item quantity or remove item |
| `/checkout` | `GET, POST` | Submit order (`FurnishFusion_Orders`), deduct stock, trigger Amazon SNS |
| `/orders` | `GET` | View user order history & SNS confirmation receipt IDs |
| `/admin` | `GET, POST` | Manage furniture collection (add/edit/delete), manage orders, inspect AWS diagnostics |
| `/api/aws/seed` | `POST` | Seed starter furniture products into active storage / DynamoDB |
| `/api/aws/test-sns` | `POST` | Send a test notification via Amazon SNS |
| `/health` | `GET` | EC2 / Elastic Load Balancer health check endpoint |
