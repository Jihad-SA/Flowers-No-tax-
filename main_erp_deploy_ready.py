import base64
import datetime
import socket
import hashlib
import json
import uuid
import random
import asyncio
import threading
import os
import sys
import logging
import sqlite3
import shutil
from pathlib import Path
from typing import List, Optional, Dict, Any

from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey, Boolean, text, func, desc, Index
from sqlalchemy.orm import declarative_base, sessionmaker, Session, relationship, joinedload, selectinload
import uvicorn
from contextlib import asynccontextmanager

# ==========================================
# 1. إعدادات قاعدة البيانات، الأمان، والسجلات
# ==========================================
def get_app_dir() -> Path:
    """يرجع مجلد التطبيق الحقيقي سواء كان التشغيل من Python أو من EXE."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent

APP_DIR = get_app_dir()
DATA_DIR = Path(os.environ.get("ERP_DATA_DIR", APP_DIR / "erp_data")).resolve()
LOG_DIR = DATA_DIR / "logs"
BACKUP_DIR = DATA_DIR / "backups"
for _folder in (DATA_DIR, LOG_DIR, BACKUP_DIR):
    _folder.mkdir(parents=True, exist_ok=True)

DB_FILE = DATA_DIR / "flower_shop_pos_2026.db"
SQLALCHEMY_DATABASE_URL = f"sqlite:///{DB_FILE.as_posix()}"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "erp.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("flower_shop_erp")

engine = create_engine(
    SQLALCHEMY_DATABASE_URL,
    connect_args={"check_same_thread": False, "timeout": 30},
    pool_size=20,
    max_overflow=0,
    pool_pre_ping=True,
)

with engine.connect() as conn:
    conn.execute(text("PRAGMA journal_mode=WAL;"))
    conn.execute(text("PRAGMA synchronous=NORMAL;"))
    conn.execute(text("PRAGMA cache_size=-64000;"))
    conn.execute(text("PRAGMA foreign_keys=ON;"))

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

def get_utc_now():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)

def backup_database(reason: str = "manual") -> Optional[str]:
    """نسخ آمن لقاعدة SQLite باستخدام SQLite Backup API حتى مع WAL."""
    if not DB_FILE.exists():
        return None
    safe_reason = "".join(ch for ch in reason if ch.isalnum() or ch in ("_", "-"))[:30] or "backup"
    stamp = get_utc_now().strftime("%Y%m%d_%H%M%S")
    target = BACKUP_DIR / f"flower_shop_pos_2026_{stamp}_{safe_reason}.db"
    try:
        source = sqlite3.connect(str(DB_FILE))
        destination = sqlite3.connect(str(target))
        with destination:
            source.backup(destination)
        destination.close()
        source.close()
        logger.info("Database backup created: %s", target)
        return str(target)
    except Exception:
        logger.exception("Database backup failed")
        return None

def cleanup_old_backups(keep: int = 20) -> None:
    try:
        files = sorted(BACKUP_DIR.glob("flower_shop_pos_2026_*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
        for old_file in files[keep:]:
            old_file.unlink(missing_ok=True)
    except Exception:
        logger.exception("Cleanup old backups failed")

# ==========================================
# 2. نماذج قاعدة البيانات (Database Models)
# ==========================================
class AccountDB(Base):
    __tablename__ = "accounts"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, index=True)
    name = Column(String, index=True)
    account_type = Column(String, index=True)
    parent_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    is_active = Column(Boolean, default=True)
    parent = relationship("AccountDB", remote_side=[id], backref="sub_accounts")

class CostCenterDB(Base):
    __tablename__ = "cost_centers"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, index=True)
    name = Column(String) 
    is_active = Column(Boolean, default=True)

class JournalEntryDB(Base):
    __tablename__ = "journal_entries"
    id = Column(Integer, primary_key=True, index=True)
    reference = Column(String, unique=True, index=True)
    date = Column(DateTime, default=get_utc_now, index=True)
    description = Column(String) 
    source_document = Column(String, index=True, nullable=True) 
    status = Column(String, default="Posted")
    items = relationship("JournalItemDB", back_populates="entry", cascade="all, delete-orphan")

class JournalItemDB(Base):
    __tablename__ = "journal_items"
    id = Column(Integer, primary_key=True, index=True)
    entry_id = Column(Integer, ForeignKey("journal_entries.id", ondelete="CASCADE"), index=True)
    account_id = Column(Integer, ForeignKey("accounts.id"), index=True)
    cost_center_id = Column(Integer, ForeignKey("cost_centers.id"), nullable=True)
    debit = Column(Float, default=0.0)
    credit = Column(Float, default=0.0)
    description = Column(String, nullable=True)
    entry = relationship("JournalEntryDB", back_populates="items")
    account = relationship("AccountDB")

class FinancialSettingDB(Base):
    __tablename__ = "financial_settings"
    id = Column(Integer, primary_key=True, index=True)
    cash_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    mada_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    customer_receivables_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    sales_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    inventory_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    cogs_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    vat_payable_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)

class SettingsDB(Base):
    __tablename__ = "settings"
    id = Column(Integer, primary_key=True, index=True)
    company_name = Column(String, default="بوتيك الورد الجميل")
    tax_number = Column(String, default="")
    vat_rate = Column(Float, default=0.0)
    receipt_header = Column(String, default="نهديك أجمل الزهور")
    receipt_footer = Column(String, default="شكراً لزيارتكم لبوتيك الورد")
    allow_negative_stock = Column(Boolean, default=False)

class UserDB(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    pin_code = Column(String, unique=True, index=True)
    role = Column(String, default="Cashier")

class ShiftDB(Base):
    __tablename__ = "shifts"
    id = Column(Integer, primary_key=True, index=True)
    cashier_name = Column(String)
    start_time = Column(DateTime, default=get_utc_now)
    end_time = Column(DateTime, nullable=True)
    status = Column(String, default="Open")

class ExpenseDB(Base):
    __tablename__ = "expenses"
    id = Column(Integer, primary_key=True, index=True)
    shift_id = Column(Integer, ForeignKey("shifts.id"))
    amount = Column(Float)
    reason = Column(String)
    timestamp = Column(DateTime, default=get_utc_now)

class ProductDB(Base):
    __tablename__ = "products"
    id = Column(Integer, primary_key=True, index=True)
    barcode = Column(String, index=True, nullable=True)
    name = Column(String, index=True)
    category = Column(String, default="عام", index=True)
    price = Column(Float)
    cost_price = Column(Float, default=0.0)
    uom = Column(String, default="حبة")
    stock_quantity = Column(Float, default=100.0)
    low_stock_level = Column(Float, default=0.0)       # حد إعادة الطلب / تنبيه النقص
    max_stock_level = Column(Float, default=0.0)       # حد أعلى اختياري للمخزون
    opening_stock = Column(Float, default=0.0)         # رصيد افتتاحي للتوثيق
    is_taxable = Column(Boolean, default=False)
    is_active = Column(Boolean, default=True, index=True)  # إخفاء/إظهار الصنف بدون حذف بياناته
    income_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)
    expense_account_id = Column(Integer, ForeignKey("accounts.id"), nullable=True)

class CategoryDB(Base):
    """تصنيفات الأصناف. المنتجات تبقى محتفظة بحقل category النصي للتوافق مع قواعد البيانات القديمة."""
    __tablename__ = "product_categories"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    description = Column(String, nullable=True)
    sort_order = Column(Integer, default=0, index=True)
    is_active = Column(Boolean, default=True, index=True)
    created_at = Column(DateTime, default=get_utc_now)
    updated_at = Column(DateTime, default=get_utc_now)

class CustomerDB(Base):
    __tablename__ = "customers"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    phone = Column(String, index=True, nullable=True)
    points = Column(Integer, default=0)
    balance = Column(Float, default=0.0)
    credit_limit = Column(Float, default=0.0)          # 0 يعني غير محدود
    is_active = Column(Boolean, default=True, index=True)
    last_purchase_at = Column(DateTime, nullable=True, index=True)

class CustomerLedgerDB(Base):
    __tablename__ = "customer_ledger"
    id = Column(Integer, primary_key=True, index=True)
    customer_id = Column(Integer, ForeignKey("customers.id"), index=True)
    invoice_id = Column(Integer, ForeignKey("invoices.id"), nullable=True, index=True)
    return_id = Column(Integer, ForeignKey("returns.id"), nullable=True, index=True)
    movement_type = Column(String, index=True)  # CreditSale, Payment, Return
    debit = Column(Float, default=0.0)
    credit = Column(Float, default=0.0)
    balance_after = Column(Float, default=0.0)
    payment_method = Column(String, nullable=True)
    notes = Column(String, nullable=True)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    customer = relationship("CustomerDB")

class SupplierDB(Base):
    __tablename__ = "suppliers"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    phone = Column(String, nullable=True)
    company = Column(String, nullable=True)
    balance = Column(Float, default=0.0)  # رصيد مستحق للمورد
    credit_limit = Column(Float, default=0.0)          # 0 يعني غير محدود
    is_active = Column(Boolean, default=True, index=True)
    last_purchase_at = Column(DateTime, nullable=True, index=True)

class SupplierLedgerDB(Base):
    __tablename__ = "supplier_ledger"
    id = Column(Integer, primary_key=True, index=True)
    supplier_id = Column(Integer, ForeignKey("suppliers.id"), index=True)
    purchase_id = Column(Integer, ForeignKey("purchases.id"), nullable=True, index=True)
    movement_type = Column(String, index=True)  # CreditPurchase, Payment, Adjustment
    debit = Column(Float, default=0.0)   # يزيد رصيد المورد / مشتريات آجلة
    credit = Column(Float, default=0.0)  # يقلل رصيد المورد / سداد
    balance_after = Column(Float, default=0.0)
    payment_method = Column(String, nullable=True, index=True)
    notes = Column(String, nullable=True)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    supplier = relationship("SupplierDB")

class InvoiceDB(Base):
    __tablename__ = "invoices"
    id = Column(Integer, primary_key=True, index=True)
    uuid = Column(String, unique=True, index=True)  # داخلي فقط
    invoice_number = Column(Integer, unique=True, index=True, nullable=True)  # الرقم الظاهر للعميل: 1001, 1002...
    invoice_hash = Column(String)
    total_amount = Column(Float)
    total_cost = Column(Float, default=0.0)
    vat_amount = Column(Float, default=0.0)
    discount_amount = Column(Float, default=0.0)
    payment_method = Column(String, index=True)
    payment_status = Column(String, default="Paid", index=True)
    paid_amount = Column(Float, default=0.0)
    due_amount = Column(Float, default=0.0)
    split_cash = Column(Float, default=0.0)
    split_mada = Column(Float, default=0.0)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    qr_code_base64 = Column(String)
    customer_id = Column(Integer, ForeignKey("customers.id"), nullable=True)
    cashier_name = Column(String, nullable=True)
    journal_entry_id = Column(Integer, ForeignKey("journal_entries.id"), nullable=True)
    
    items = relationship("InvoiceItemDB", back_populates="invoice")
    customer = relationship("CustomerDB")

class InvoiceItemDB(Base):
    __tablename__ = "invoice_items"
    id = Column(Integer, primary_key=True, index=True)
    invoice_id = Column(Integer, ForeignKey("invoices.id"), index=True)
    product_id = Column(Integer, ForeignKey("products.id"), index=True)
    quantity = Column(Float)
    price_at_sale = Column(Float)
    cost_at_sale = Column(Float, default=0.0)
    
    invoice = relationship("InvoiceDB", back_populates="items")
    product = relationship("ProductDB")

class ReturnDB(Base):
    __tablename__ = "returns"
    id = Column(Integer, primary_key=True, index=True)
    original_invoice_uuid = Column(String, index=True)  # للتوافق مع الإصدارات القديمة
    original_invoice_id = Column(Integer, ForeignKey("invoices.id"), nullable=True, index=True)
    return_uuid = Column(String, unique=True, index=True)  # داخلي فقط
    return_number = Column(Integer, unique=True, index=True, nullable=True)  # الرقم الظاهر للمرتجع
    total_returned = Column(Float)
    vat_returned = Column(Float, default=0.0)
    returned_items_count = Column(Float, default=0.0)  # كمية إجمالية، محفوظة للتوافق
    total_return_qty = Column(Float, default=0.0)
    unique_products_count = Column(Integer, default=0)
    customer_id = Column(Integer, ForeignKey("customers.id"), nullable=True, index=True)
    cashier_name = Column(String, nullable=True)
    payment_method = Column(String, nullable=True, index=True)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    journal_entry_id = Column(Integer, ForeignKey("journal_entries.id"), nullable=True)
    original_invoice = relationship("InvoiceDB")
    customer = relationship("CustomerDB")
    items = relationship("ReturnItemDB", back_populates="return_doc", cascade="all, delete-orphan")

class ReturnItemDB(Base):
    __tablename__ = "return_items"
    id = Column(Integer, primary_key=True, index=True)
    return_id = Column(Integer, ForeignKey("returns.id", ondelete="CASCADE"), index=True)
    invoice_item_id = Column(Integer, ForeignKey("invoice_items.id"), nullable=True, index=True)
    product_id = Column(Integer, ForeignKey("products.id"), index=True)
    quantity = Column(Float, default=0.0)
    price_at_sale = Column(Float, default=0.0)
    cost_at_sale = Column(Float, default=0.0)
    line_subtotal = Column(Float, default=0.0)
    vat_amount = Column(Float, default=0.0)
    line_total = Column(Float, default=0.0)
    return_doc = relationship("ReturnDB", back_populates="items")
    invoice_item = relationship("InvoiceItemDB")
    product = relationship("ProductDB")

class PurchaseDB(Base):
    __tablename__ = "purchases"
    id = Column(Integer, primary_key=True, index=True)
    uuid = Column(String, unique=True, index=True)
    purchase_number = Column(Integer, unique=True, index=True, nullable=True)
    supplier_id = Column(Integer, ForeignKey("suppliers.id"), nullable=True, index=True)
    total_amount = Column(Float, default=0.0)
    payment_method = Column(String, default="Cash", index=True)
    payment_status = Column(String, default="Paid", index=True)
    paid_amount = Column(Float, default=0.0)
    due_amount = Column(Float, default=0.0)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    journal_entry_id = Column(Integer, ForeignKey("journal_entries.id"), nullable=True)
    
    supplier = relationship("SupplierDB")
    items = relationship("PurchaseItemDB", back_populates="purchase")

class PurchaseItemDB(Base):
    __tablename__ = "purchase_items"
    id = Column(Integer, primary_key=True, index=True)
    purchase_id = Column(Integer, ForeignKey("purchases.id"), index=True)
    product_id = Column(Integer, ForeignKey("products.id"), index=True)
    quantity = Column(Float)
    cost_price = Column(Float)
    
    purchase = relationship("PurchaseDB", back_populates="items")
    product = relationship("ProductDB")

class PurchaseReturnDB(Base):
    """سند مرتجع شراء: إرجاع أصناف للمورد مع تخفيض المخزون ورصيد المورد."""
    __tablename__ = "purchase_returns"
    id = Column(Integer, primary_key=True, index=True)
    return_uuid = Column(String, unique=True, index=True)
    purchase_return_number = Column(Integer, unique=True, index=True, nullable=True)
    original_purchase_id = Column(Integer, ForeignKey("purchases.id"), nullable=True, index=True)
    original_purchase_uuid = Column(String, nullable=True, index=True)
    supplier_id = Column(Integer, ForeignKey("suppliers.id"), nullable=True, index=True)
    total_returned = Column(Float, default=0.0)
    returned_items_count = Column(Float, default=0.0)
    unique_products_count = Column(Integer, default=0)
    payment_method = Column(String, nullable=True, index=True)
    notes = Column(String, nullable=True)
    timestamp = Column(DateTime, default=get_utc_now, index=True)

    purchase = relationship("PurchaseDB")
    supplier = relationship("SupplierDB")
    items = relationship("PurchaseReturnItemDB", back_populates="return_doc", cascade="all, delete-orphan")

class PurchaseReturnItemDB(Base):
    __tablename__ = "purchase_return_items"
    id = Column(Integer, primary_key=True, index=True)
    purchase_return_id = Column(Integer, ForeignKey("purchase_returns.id", ondelete="CASCADE"), index=True)
    purchase_item_id = Column(Integer, ForeignKey("purchase_items.id"), nullable=True, index=True)
    product_id = Column(Integer, ForeignKey("products.id"), index=True)
    quantity = Column(Float, default=0.0)
    cost_price = Column(Float, default=0.0)
    line_total = Column(Float, default=0.0)

    return_doc = relationship("PurchaseReturnDB", back_populates="items")
    purchase_item = relationship("PurchaseItemDB")
    product = relationship("ProductDB")

class InventoryAdjustmentDB(Base):
    __tablename__ = "inventory_adjustments"
    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, ForeignKey("products.id"))
    adjustment_type = Column(String) 
    old_qty = Column(Float)
    new_qty = Column(Float)
    cost_price = Column(Float) 
    notes = Column(String)
    timestamp = Column(DateTime, default=get_utc_now)
    product = relationship("ProductDB")


class InventoryMovementDB(Base):
    """سجل حركة المخزون لكل صنف. لا يحذف أي بيانات قديمة، ويُستخدم للحركات الجديدة بعد هذا الإصدار."""
    __tablename__ = "inventory_movements"
    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, ForeignKey("products.id"), index=True)
    movement_type = Column(String, index=True)  # Sale, Purchase, ReturnSale, Adjustment, Damage, OpeningBalance
    source_type = Column(String, nullable=True, index=True)
    source_id = Column(Integer, nullable=True, index=True)
    qty_in = Column(Float, default=0.0)
    qty_out = Column(Float, default=0.0)
    balance_before = Column(Float, default=0.0)
    balance_after = Column(Float, default=0.0)
    unit_cost = Column(Float, default=0.0)
    unit_price = Column(Float, default=0.0)
    notes = Column(String, nullable=True)
    timestamp = Column(DateTime, default=get_utc_now, index=True)
    product = relationship("ProductDB")

class QuotationDB(Base):
    __tablename__ = "quotations"
    id = Column(Integer, primary_key=True, index=True)
    uuid = Column(String, unique=True, index=True)
    customer_id = Column(Integer, ForeignKey("customers.id"), nullable=True)
    customer_name = Column(String)
    total_amount = Column(Float)
    timestamp = Column(DateTime, default=get_utc_now)
    items = relationship("QuotationItemDB", back_populates="quotation", cascade="all, delete-orphan")

class QuotationItemDB(Base):
    __tablename__ = "quotation_items"
    id = Column(Integer, primary_key=True, index=True)
    quotation_id = Column(Integer, ForeignKey("quotations.id"))
    product_id = Column(Integer, ForeignKey("products.id"))
    product_name = Column(String)
    quantity = Column(Float)
    price = Column(Float)
    cost_price = Column(Float, default=0.0)
    quotation = relationship("QuotationDB", back_populates="items")

class GeneralExpenseDB(Base):
    __tablename__ = "general_expenses"
    id = Column(Integer, primary_key=True, index=True)
    category = Column(String)
    amount = Column(Float)
    notes = Column(String)
    timestamp = Column(DateTime, default=get_utc_now)

class EmployeeDB(Base):
    __tablename__ = "employees"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    phone = Column(String)
    base_salary = Column(Float, default=0.0)
    is_active = Column(Boolean, default=True)
    join_date = Column(DateTime, default=get_utc_now)

class EmployeeAdvanceDB(Base):
    __tablename__ = "employee_advances"
    id = Column(Integer, primary_key=True, index=True)
    employee_id = Column(Integer, ForeignKey("employees.id"))
    amount = Column(Float)
    notes = Column(String)
    is_deducted = Column(Boolean, default=False)
    timestamp = Column(DateTime, default=get_utc_now)
    employee = relationship("EmployeeDB")

class SalaryPaymentDB(Base):
    __tablename__ = "salary_payments"
    id = Column(Integer, primary_key=True, index=True)
    employee_id = Column(Integer, ForeignKey("employees.id"))
    month_year = Column(String) 
    base_amount = Column(Float)
    deducted_advances = Column(Float)
    net_paid = Column(Float)
    timestamp = Column(DateTime, default=get_utc_now)
    employee = relationship("EmployeeDB")

backup_database("before_migrations")

migrations = [
    "ALTER TABLE invoice_items ADD COLUMN cost_at_sale FLOAT DEFAULT 0.0;",
    "ALTER TABLE invoices ADD COLUMN total_cost FLOAT DEFAULT 0.0;",
    "ALTER TABLE invoices ADD COLUMN discount_amount FLOAT DEFAULT 0.0;",
    "ALTER TABLE invoices ADD COLUMN invoice_number INTEGER;",
    "ALTER TABLE invoices ADD COLUMN payment_status VARCHAR DEFAULT 'Paid';",
    "ALTER TABLE invoices ADD COLUMN paid_amount FLOAT DEFAULT 0.0;",
    "ALTER TABLE invoices ADD COLUMN due_amount FLOAT DEFAULT 0.0;",
    "ALTER TABLE financial_settings ADD COLUMN customer_receivables_account_id INTEGER;",
    "ALTER TABLE settings ADD COLUMN allow_negative_stock BOOLEAN DEFAULT 0;",
    "ALTER TABLE returns ADD COLUMN returned_items_count FLOAT DEFAULT 0.0;",
    "ALTER TABLE returns ADD COLUMN original_invoice_id INTEGER;",
    "ALTER TABLE returns ADD COLUMN return_number INTEGER;",
    "ALTER TABLE returns ADD COLUMN total_return_qty FLOAT DEFAULT 0.0;",
    "ALTER TABLE returns ADD COLUMN unique_products_count INTEGER DEFAULT 0;",
    "ALTER TABLE returns ADD COLUMN customer_id INTEGER;",
    "ALTER TABLE returns ADD COLUMN cashier_name VARCHAR;",
    "ALTER TABLE returns ADD COLUMN payment_method VARCHAR;",
    "CREATE INDEX IF NOT EXISTS ix_invoices_invoice_number ON invoices(invoice_number);",
    "CREATE INDEX IF NOT EXISTS ix_invoices_payment_method ON invoices(payment_method);",
    "CREATE INDEX IF NOT EXISTS ix_returns_return_number ON returns(return_number);",
    "CREATE INDEX IF NOT EXISTS ix_returns_original_invoice_id ON returns(original_invoice_id);",
    "CREATE INDEX IF NOT EXISTS ix_returns_payment_method ON returns(payment_method);",
    "ALTER TABLE products ADD COLUMN is_active BOOLEAN DEFAULT 1;",
    "ALTER TABLE products ADD COLUMN low_stock_level FLOAT DEFAULT 0.0;",
    "ALTER TABLE products ADD COLUMN max_stock_level FLOAT DEFAULT 0.0;",
    "ALTER TABLE products ADD COLUMN opening_stock FLOAT DEFAULT 0.0;",
    "CREATE INDEX IF NOT EXISTS ix_products_active_category ON products(is_active, category);",
    "ALTER TABLE customers ADD COLUMN credit_limit FLOAT DEFAULT 0.0;",
    "ALTER TABLE customers ADD COLUMN is_active BOOLEAN DEFAULT 1;",
    "ALTER TABLE customers ADD COLUMN last_purchase_at DATETIME;",
    "ALTER TABLE suppliers ADD COLUMN balance FLOAT DEFAULT 0.0;",
    "ALTER TABLE suppliers ADD COLUMN credit_limit FLOAT DEFAULT 0.0;",
    "ALTER TABLE suppliers ADD COLUMN is_active BOOLEAN DEFAULT 1;",
    "ALTER TABLE suppliers ADD COLUMN last_purchase_at DATETIME;",
    "ALTER TABLE purchases ADD COLUMN purchase_number INTEGER;",
    "ALTER TABLE purchases ADD COLUMN payment_method VARCHAR DEFAULT 'Cash';",
    "ALTER TABLE purchases ADD COLUMN payment_status VARCHAR DEFAULT 'Paid';",
    "ALTER TABLE purchases ADD COLUMN paid_amount FLOAT DEFAULT 0.0;",
    "ALTER TABLE purchases ADD COLUMN due_amount FLOAT DEFAULT 0.0;",
    "CREATE INDEX IF NOT EXISTS ix_purchases_supplier_id ON purchases(supplier_id);",
    "CREATE INDEX IF NOT EXISTS ix_purchases_payment_method ON purchases(payment_method);",
    "CREATE INDEX IF NOT EXISTS ix_purchases_payment_status ON purchases(payment_status);",
    "CREATE INDEX IF NOT EXISTS ix_purchases_purchase_number ON purchases(purchase_number);",
    "CREATE INDEX IF NOT EXISTS ix_invoice_items_invoice_product ON invoice_items(invoice_id, product_id);",
    "CREATE INDEX IF NOT EXISTS ix_return_items_invoice_item ON return_items(invoice_item_id);",
    "CREATE INDEX IF NOT EXISTS ix_customer_ledger_customer_date ON customer_ledger(customer_id, timestamp);",
    "CREATE INDEX IF NOT EXISTS ix_supplier_ledger_supplier_date ON supplier_ledger(supplier_id, timestamp);",
    "CREATE INDEX IF NOT EXISTS ix_inventory_movements_product_date ON inventory_movements(product_id, timestamp);",
    "CREATE INDEX IF NOT EXISTS ix_inventory_movements_type_date ON inventory_movements(movement_type, timestamp);",
    "CREATE INDEX IF NOT EXISTS ix_purchase_returns_number ON purchase_returns(purchase_return_number);",
    "CREATE INDEX IF NOT EXISTS ix_purchase_returns_purchase ON purchase_returns(original_purchase_id);",
    "CREATE INDEX IF NOT EXISTS ix_purchase_returns_supplier_date ON purchase_returns(supplier_id, timestamp);",
    "CREATE INDEX IF NOT EXISTS ix_purchase_return_items_purchase_item ON purchase_return_items(purchase_item_id);",
    "CREATE INDEX IF NOT EXISTS ix_purchase_return_items_product ON purchase_return_items(product_id);"
]
for sql in migrations:
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
    except Exception:
        # أعمدة موجودة مسبقاً أو قاعدة قديمة؛ لا نوقف النظام، فقط نسجل عند الحاجة.
        logger.debug("Migration skipped or already applied: %s", sql)

Base.metadata.create_all(bind=engine)
cleanup_old_backups()

def run_post_migrations():
    """Safe data backfill that keeps old databases compatible with the new visible numbers."""
    try:
        with engine.begin() as conn:
            conn.execute(text("UPDATE invoices SET invoice_number = id + 1000 WHERE invoice_number IS NULL"))
            conn.execute(text("UPDATE invoices SET payment_status = CASE WHEN COALESCE(due_amount, 0) > 0 THEN 'Unpaid' ELSE 'Paid' END WHERE payment_status IS NULL"))
            conn.execute(text("UPDATE invoices SET paid_amount = COALESCE(total_amount, 0) WHERE paid_amount IS NULL"))
            conn.execute(text("UPDATE invoices SET due_amount = 0 WHERE due_amount IS NULL"))
            conn.execute(text("UPDATE returns SET return_number = id + 1000 WHERE return_number IS NULL"))
            conn.execute(text("UPDATE returns SET total_return_qty = COALESCE(returned_items_count, 0) WHERE total_return_qty IS NULL"))
            conn.execute(text("UPDATE purchases SET payment_method = 'Cash' WHERE payment_method IS NULL OR payment_method = ''"))
            conn.execute(text("UPDATE purchases SET paid_amount = COALESCE(total_amount, 0) WHERE paid_amount IS NULL"))
            conn.execute(text("UPDATE purchases SET due_amount = 0 WHERE due_amount IS NULL"))
            conn.execute(text("UPDATE purchases SET payment_status = CASE WHEN COALESCE(due_amount, 0) > 0 THEN 'Unpaid' ELSE 'Paid' END WHERE payment_status IS NULL OR payment_status = ''"))
            conn.execute(text("UPDATE purchases SET purchase_number = id + 5000 WHERE purchase_number IS NULL"))
            conn.execute(text("UPDATE purchase_returns SET purchase_return_number = id + 8000 WHERE purchase_return_number IS NULL"))
            conn.execute(text("UPDATE customers SET credit_limit = COALESCE(credit_limit, 0), is_active = COALESCE(is_active, 1)"))
            conn.execute(text("UPDATE suppliers SET credit_limit = COALESCE(credit_limit, 0), is_active = COALESCE(is_active, 1)"))
            conn.execute(text("UPDATE suppliers SET balance = COALESCE((SELECT SUM(COALESCE(due_amount, 0)) FROM purchases WHERE purchases.supplier_id = suppliers.id), 0) WHERE balance IS NULL"))
    except Exception:
        pass

run_post_migrations()
try:
    with engine.begin() as conn:
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_return_items_invoice_item ON return_items(invoice_item_id);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_return_items_product ON return_items(product_id);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_supplier_ledger_supplier_date ON supplier_ledger(supplier_id, timestamp);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_product_categories_active_order ON product_categories(is_active, sort_order, name);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_inventory_movements_product_date ON inventory_movements(product_id, timestamp);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_inventory_movements_type_date ON inventory_movements(movement_type, timestamp);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_purchase_returns_number ON purchase_returns(purchase_return_number);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_purchase_returns_supplier_date ON purchase_returns(supplier_id, timestamp);"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_purchase_return_items_purchase_item ON purchase_return_items(purchase_item_id);"))
        # إنشاء تصنيفات من الأصناف الموجودة عند تحديث قاعدة قديمة.
        conn.execute(text("INSERT OR IGNORE INTO product_categories (name, description, sort_order, is_active, created_at, updated_at) SELECT DISTINCT COALESCE(NULLIF(TRIM(category), ''), 'عام'), NULL, 100, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP FROM products"))
except Exception:
    pass


def seed_default_data() -> None:
    """
    تهيئة نظيفة لزبون جديد.
    لا يتم إنشاء أي بيانات تجريبية: لا أصناف، لا عملاء، لا موردين، لا موظفين، لا فواتير.
    يتم إنشاء الحد الأدنى الضروري فقط حتى يعمل النظام: الإعدادات، مستخدم المدير، دليل الحسابات الأساسي، والربط المحاسبي.
    """
    db = SessionLocal()
    try:
        if not db.query(SettingsDB).first():
            db.add(SettingsDB(
                company_name="اسم المؤسسة",
                tax_number="",
                vat_rate=0.0,
                receipt_header="مرحباً بكم",
                receipt_footer="شكراً لتعاملكم معنا",
                allow_negative_stock=False,
            ))

        # مستخدم مدير واحد فقط للدخول الأول. يمكن تغيير الرمز أو إضافة مستخدمين من شاشة صلاحيات النظام.
        if db.query(UserDB).count() == 0:
            db.add(UserDB(name="مدير النظام", pin_code="1234", role="Admin"))

        def account(code: str, name: str, account_type: str):
            row = db.query(AccountDB).filter(AccountDB.code == code).first()
            if not row:
                row = AccountDB(code=code, name=name, account_type=account_type, is_active=True)
                db.add(row)
                db.flush()
            return row

        cash = account("1010", "الصندوق", "Asset")
        mada = account("1020", "البنك / مدى", "Asset")
        receivables = account("1030", "ذمم العملاء", "Asset")
        inventory = account("1200", "المخزون", "Asset")
        sales = account("4000", "إيرادات المبيعات", "Income")
        cogs = account("5000", "تكلفة البضاعة المباعة", "Expense")
        account("2200", "ذمم الموردين", "Liability")
        account("6100", "المصروفات التشغيلية", "Expense")
        account("6200", "الرواتب", "Expense")
        account("6300", "التوالف", "Expense")

        fs = db.query(FinancialSettingDB).first()
        if not fs:
            fs = FinancialSettingDB()
            db.add(fs)
        fs.cash_account_id = fs.cash_account_id or cash.id
        fs.mada_account_id = fs.mada_account_id or mada.id
        fs.customer_receivables_account_id = fs.customer_receivables_account_id or receivables.id
        fs.sales_account_id = fs.sales_account_id or sales.id
        fs.inventory_account_id = fs.inventory_account_id or inventory.id
        fs.cogs_account_id = fs.cogs_account_id or cogs.id
        fs.vat_payable_account_id = None

        if db.query(CostCenterDB).count() == 0:
            db.add_all([
                CostCenterDB(code="MAIN", name="المعرض الرئيسي"),
                CostCenterDB(code="POS", name="نقطة البيع"),
            ])

        # قسم افتراضي واحد فقط لبدء العمل. لا يتم إنشاء أصناف تجريبية.
        if not db.query(CategoryDB).filter(CategoryDB.name == "عام").first():
            db.add(CategoryDB(name="عام", description="تصنيف افتراضي", sort_order=0, is_active=True))

        db.commit()
        logger.info("Clean customer database initialized successfully")
    except Exception:
        db.rollback()
        logger.exception("Clean customer database initialization failed")
    finally:
        db.close()

seed_default_data()

class LoginRequest(BaseModel): pin_code: str
class UserCreate(BaseModel): name: str; pin_code: str; role: str
class SettingsUpdate(BaseModel): company_name: str; tax_number: Optional[str] = ""; vat_rate: float = 0.0; receipt_header: str; receipt_footer: str; allow_negative_stock: bool
class ExpenseCreate(BaseModel): amount: float; reason: str
class CartItem(BaseModel): product_id: int; quantity: float; price: float; name: Optional[str] = None; cost_price: Optional[float] = 0.0
class CheckoutRequest(BaseModel): 
    items: List[CartItem]
    payment_method: str
    discount_amount: float = 0.0
    customer_id: Optional[int] = None
    paid_amount: Optional[float] = None

class ProductCreate(BaseModel): 
    name: str; barcode: Optional[str] = None; category: str
    price: float; cost_price: float = 0.0; uom: str = "حبة"
    stock_quantity: float = 100; low_stock_level: float = 0.0; max_stock_level: float = 0.0; is_taxable: bool = False

class ProductVisibilityUpdate(BaseModel):
    is_active: Optional[bool] = None

class CategoryCreate(BaseModel):
    name: str
    description: Optional[str] = None
    sort_order: int = 0
    is_active: bool = True

class CategoryUpdate(BaseModel):
    name: str
    description: Optional[str] = None
    sort_order: int = 0
    is_active: bool = True

class CategoryVisibilityUpdate(BaseModel):
    is_active: Optional[bool] = None

class CustomerCreate(BaseModel): name: str; phone: Optional[str] = None; credit_limit: float = 0.0; is_active: bool = True
class CustomerUpdate(BaseModel): name: str; phone: Optional[str] = None; credit_limit: float = 0.0; is_active: bool = True
class CustomerOpeningBalanceReq(BaseModel): amount: float; notes: Optional[str] = None
class SupplierCreate(BaseModel): name: str; phone: Optional[str] = None; company: Optional[str] = None; credit_limit: float = 0.0; is_active: bool = True
class SupplierUpdate(BaseModel): name: str; phone: Optional[str] = None; company: Optional[str] = None; credit_limit: float = 0.0; is_active: bool = True
class SupplierOpeningBalanceReq(BaseModel): amount: float; notes: Optional[str] = None
class PurchaseItemCreate(BaseModel): product_id: int; quantity: float; cost_price: float
class PurchaseCreate(BaseModel):
    supplier_id: Optional[int] = None
    items: List[PurchaseItemCreate]
    payment_method: str = "Cash"
    paid_amount: Optional[float] = None

class PurchaseReturnItemReq(BaseModel):
    product_id: Optional[int] = None
    purchase_item_id: Optional[int] = None
    quantity: float

class PurchaseReturnRequest(BaseModel):
    purchase_number: Optional[int] = None
    original_purchase_uuid: Optional[str] = None
    items: List[PurchaseReturnItemReq]
    notes: Optional[str] = None

class SupplierPaymentCreate(BaseModel):
    amount: float
    payment_method: str = "Cash"
    notes: Optional[str] = None
class CloseShiftRequest(BaseModel): actual_cash: float
class ReturnItem(BaseModel):
    product_id: int
    quantity: float
    price: Optional[float] = None
    invoice_item_id: Optional[int] = None
class ReturnRequest(BaseModel):
    original_invoice_uuid: Optional[str] = None  # للتوافق مع الواجهة القديمة
    invoice_number: Optional[int] = None
    items: List[ReturnItem]

class CustomerPaymentCreate(BaseModel):
    amount: float
    payment_method: str = "Cash"
    notes: Optional[str] = None

class GeneralExpenseCreate(BaseModel): category: str; amount: float; notes: Optional[str] = None
class EmployeeCreate(BaseModel): name: str; phone: Optional[str] = None; base_salary: float
class EmployeeUpdate(BaseModel): name: str; phone: Optional[str] = None; base_salary: float; is_active: bool = True
class AdvanceCreate(BaseModel): employee_id: int; amount: float; notes: Optional[str] = None
class ProcessSalaryReq(BaseModel): employee_id: int; month_year: str

class InventoryAdjustReq(BaseModel): product_id: int; type: str; quantity: float; notes: str
class ProductStockLevelsReq(BaseModel): low_stock_level: float = 0.0; max_stock_level: float = 0.0
class QuotationCreateReq(BaseModel): customer_id: Optional[int] = None; customer_name: str; total_amount: float; items: List[CartItem]

def get_tlv_bytes(tag: int, value: str) -> bytes:
    value_bytes = value.encode('utf-8')
    return bytes([tag, len(value_bytes)]) + value_bytes

def generate_invoice_qr(seller: str, ref_num: str, ts: str, total: float, extra: float = 0.0) -> str:
    return ""

def generate_invoice_xml_hash(invoice_data: dict) -> str:
    return hashlib.sha256(f"<Invoice><UUID>{invoice_data['uuid']}</UUID><Total>{invoice_data['total']}</Total></Invoice>".encode('utf-8')).hexdigest()

class ConnectionManager:
    def __init__(self): self.active_connections: List[WebSocket] = []
    async def connect(self, websocket: WebSocket): await websocket.accept(); self.active_connections.append(websocket)
    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections: self.active_connections.remove(websocket)
    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try: await connection.send_text(message)
            except: pass

manager = ConnectionManager()

@asynccontextmanager
async def lifespan(app: FastAPI):
    backup_database("startup")
    cleanup_old_backups()
    logger.info("ERP started. DB=%s", DB_FILE)
    yield
    for connection in manager.active_connections:
        await connection.close()
    logger.info("ERP stopped")

app = FastAPI(title="Flower Shop ERP", lifespan=lifespan)

@app.middleware("http")
async def production_safety_middleware(request: Request, call_next):
    """حماية عامة: لا نعرض Traceback للمستخدم، ونسجل الأخطاء، ونضيف ترويسات أمان."""
    try:
        response = await call_next(request)
    except HTTPException as exc:
        response = JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
    except Exception:
        request_id = uuid.uuid4().hex[:10]
        logger.exception("Unhandled request error id=%s method=%s path=%s", request_id, request.method, request.url.path)
        response = JSONResponse(
            status_code=500,
            content={
                "detail": "حدث خطأ غير متوقع. تم تسجيل الخطأ في ملف السجلات.",
                "request_id": request_id,
            },
        )

    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "SAMEORIGIN"
    response.headers["Referrer-Policy"] = "same-origin"
    response.headers["Cache-Control"] = "no-store" if request.url.path.startswith("/api/") else "no-cache"
    return response

@app.get("/health")
async def health_check():
    return {"status": "ok", "db": str(DB_FILE), "time": get_utc_now().isoformat()}

@app.post("/api/admin/backup")
async def create_manual_backup():
    path = backup_database("manual")
    if not path:
        raise HTTPException(500, "تعذر إنشاء النسخة الاحتياطية")
    cleanup_old_backups()
    return {"message": "تم إنشاء نسخة احتياطية", "path": path}

def get_db():
    db = SessionLocal()
    try: yield db
    finally: db.close()

def get_default_settings_payload() -> Dict[str, Any]:
    return {
        "company_name": "بوتيك الورد الجميل",
        "tax_number": "",
        "vat_rate": 0.0,
        "receipt_header": "نهديك أجمل الزهور",
        "receipt_footer": "شكراً لزيارتكم لبوتيك الورد",
        "allow_negative_stock": False,
    }

def get_or_create_settings(db: Session) -> SettingsDB:
    settings = db.query(SettingsDB).first()
    if not settings:
        settings = SettingsDB(**get_default_settings_payload())
        db.add(settings)
        db.flush()
    return settings

def assign_invoice_number(db: Session, inv: InvoiceDB) -> int:
    if getattr(inv, "invoice_number", None):
        return int(inv.invoice_number)
    max_num = db.query(func.max(InvoiceDB.invoice_number)).scalar()
    inv.invoice_number = max(int(max_num or 1000) + 1, 1001)
    return int(inv.invoice_number)

def assign_return_number(db: Session, ret: ReturnDB) -> int:
    if getattr(ret, "return_number", None):
        return int(ret.return_number)
    max_num = db.query(func.max(ReturnDB.return_number)).scalar()
    ret.return_number = max(int(max_num or 1000) + 1, 1001)
    return int(ret.return_number)

def refresh_invoice_payment_status(inv: InvoiceDB):
    due = max(float(inv.due_amount or 0.0), 0.0)
    inv.due_amount = due
    if due <= 0.0001:
        inv.due_amount = 0.0
        inv.payment_status = "Paid"
    elif float(inv.paid_amount or 0.0) > 0:
        inv.payment_status = "Partial"
    else:
        inv.payment_status = "Unpaid"

def normalize_payment_method(method: str) -> str:
    value = (method or "Cash").strip()
    aliases = {
        "نقدي": "Cash", "cash": "Cash", "Cash": "Cash",
        "مدى": "Mada", "mada": "Mada", "Mada": "Mada", "Card": "Mada",
        "آجل": "Credit", "اجل": "Credit", "credit": "Credit", "Credit": "Credit", "OnAccount": "Credit"
    }
    return aliases.get(value, value)

def payment_method_label(method: str) -> str:
    return {"Cash": "نقدي", "Mada": "مدى", "Credit": "آجل"}.get(normalize_payment_method(method), method or "-")

def refresh_purchase_payment_status(po: PurchaseDB) -> None:
    due = max(float(po.due_amount or 0.0), 0.0)
    paid = max(float(po.paid_amount or 0.0), 0.0)
    total = max(float(po.total_amount or 0.0), 0.0)
    if due <= 0.0001:
        po.due_amount = 0.0
        po.payment_status = "Paid"
    elif paid > 0:
        po.payment_status = "Partial"
    else:
        po.payment_status = "Unpaid"
    if paid > total:
        po.paid_amount = total

def add_supplier_ledger_entry(db: Session, supplier: SupplierDB, movement_type: str, debit: float = 0.0, credit: float = 0.0, purchase_id: Optional[int] = None, payment_method: Optional[str] = None, notes: Optional[str] = None) -> SupplierLedgerDB:
    current_balance = float(supplier.balance or 0.0)
    next_balance = max(current_balance + float(debit or 0.0) - float(credit or 0.0), 0.0)
    supplier.balance = next_balance
    row = SupplierLedgerDB(
        supplier_id=supplier.id,
        purchase_id=purchase_id,
        movement_type=movement_type,
        debit=float(debit or 0.0),
        credit=float(credit or 0.0),
        balance_after=next_balance,
        payment_method=normalize_payment_method(payment_method or "Cash"),
        notes=notes,
    )
    db.add(row)
    return row


def assign_purchase_number(db: Session, po: PurchaseDB) -> int:
    if getattr(po, "purchase_number", None):
        return int(po.purchase_number)
    max_num = db.query(func.max(PurchaseDB.purchase_number)).scalar()
    po.purchase_number = max(int(max_num or 5000) + 1, 5001)
    return int(po.purchase_number)


def assign_purchase_return_number(db: Session, ret: PurchaseReturnDB) -> int:
    if getattr(ret, "purchase_return_number", None):
        return int(ret.purchase_return_number)
    max_num = db.query(func.max(PurchaseReturnDB.purchase_return_number)).scalar()
    ret.purchase_return_number = max(int(max_num or 8000) + 1, 8001)
    return int(ret.purchase_return_number)


def record_inventory_movement(
    db: Session,
    product: ProductDB,
    movement_type: str,
    qty_in: float = 0.0,
    qty_out: float = 0.0,
    balance_before: Optional[float] = None,
    balance_after: Optional[float] = None,
    source_type: Optional[str] = None,
    source_id: Optional[int] = None,
    unit_cost: Optional[float] = None,
    unit_price: Optional[float] = None,
    notes: Optional[str] = None,
) -> InventoryMovementDB:
    before = float(product.stock_quantity or 0.0) if balance_before is None else float(balance_before or 0.0)
    after = float(product.stock_quantity or 0.0) if balance_after is None else float(balance_after or 0.0)
    row = InventoryMovementDB(
        product_id=product.id,
        movement_type=movement_type,
        source_type=source_type,
        source_id=source_id,
        qty_in=float(qty_in or 0.0),
        qty_out=float(qty_out or 0.0),
        balance_before=before,
        balance_after=after,
        unit_cost=float(unit_cost if unit_cost is not None else (product.cost_price or 0.0)),
        unit_price=float(unit_price if unit_price is not None else (product.price or 0.0)),
        notes=notes,
    )
    db.add(row)
    return row

def aging_bucket(age_days: int) -> str:
    if age_days <= 30:
        return "0_30"
    if age_days <= 60:
        return "31_60"
    if age_days <= 90:
        return "61_90"
    return "over_90"

def empty_aging() -> Dict[str, float]:
    return {"0_30": 0.0, "31_60": 0.0, "61_90": 0.0, "over_90": 0.0}

def ensure_invoice_number(inv: InvoiceDB) -> int:
    if not getattr(inv, "invoice_number", None):
        inv.invoice_number = (inv.id or 0) + 1000
    return inv.invoice_number

def ensure_return_number(ret: ReturnDB) -> int:
    if not getattr(ret, "return_number", None):
        ret.return_number = (ret.id or 0) + 1000
    return ret.return_number

def parse_date(value: str, end_of_day: bool = False) -> Optional[datetime.datetime]:
    if not value:
        return None
    try:
        dt = datetime.datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(400, "صيغة التاريخ غير صحيحة. استخدم YYYY-MM-DD")
    return dt + datetime.timedelta(days=1) if end_of_day else dt

def date_filter(query, model, start_date: str = "", end_date: str = ""):
    start = parse_date(start_date)
    end = parse_date(end_date, True)
    if start:
        query = query.filter(model.timestamp >= start)
    if end:
        query = query.filter(model.timestamp < end)
    return query

def invoice_by_visible_number(db: Session, q: str) -> InvoiceDB:
    q_clean = str(q or "").strip()
    if not q_clean.isdigit():
        raise HTTPException(400, "البحث مسموح برقم الفاتورة المتسلسل فقط، ولا يقبل UUID الطويل")
    invoice_number = int(q_clean)
    inv = (db.query(InvoiceDB)
           .options(selectinload(InvoiceDB.items).selectinload(InvoiceItemDB.product), joinedload(InvoiceDB.customer))
           .filter(InvoiceDB.invoice_number == invoice_number)
           .first())
    if not inv and invoice_number > 1000:
        # توافق مع قواعد البيانات القديمة قبل إضافة العمود، حيث invoice_number = id + 1000
        inv = (db.query(InvoiceDB)
               .options(selectinload(InvoiceDB.items).selectinload(InvoiceItemDB.product), joinedload(InvoiceDB.customer))
               .filter(InvoiceDB.id == invoice_number - 1000)
               .first())
        if inv and not inv.invoice_number:
            inv.invoice_number = invoice_number
            db.flush()
    if not inv:
        raise HTTPException(404, "الفاتورة غير موجودة")
    ensure_invoice_number(inv)
    return inv

def get_invoice_returned_map(db: Session, invoice_id: int) -> Dict[int, float]:
    rows = (db.query(ReturnItemDB.invoice_item_id, func.coalesce(func.sum(ReturnItemDB.quantity), 0.0))
            .join(ReturnDB, ReturnDB.id == ReturnItemDB.return_id)
            .filter(ReturnDB.original_invoice_id == invoice_id, ReturnItemDB.invoice_item_id.isnot(None))
            .group_by(ReturnItemDB.invoice_item_id)
            .all())
    return {int(row[0]): float(row[1] or 0.0) for row in rows if row[0] is not None}

def payment_account_id(fin_settings: Optional[FinancialSettingDB], method: str) -> Optional[int]:
    if not fin_settings:
        return None
    normalized = normalize_payment_method(method)
    if normalized == "Mada":
        return fin_settings.mada_account_id
    if normalized == "Credit":
        return getattr(fin_settings, "customer_receivables_account_id", None) or fin_settings.cash_account_id
    return fin_settings.cash_account_id

def serialize_invoice_for_return(inv: InvoiceDB, db: Session) -> Dict[str, Any]:
    returned_map = get_invoice_returned_map(db, inv.id)
    subtotal_before_discount = sum((i.quantity or 0) * (i.price_at_sale or 0) for i in inv.items)
    net_before_vat = max((inv.total_amount or 0) - (inv.vat_amount or 0), 0.0)
    discount_ratio = (inv.discount_amount or 0.0) / subtotal_before_discount if subtotal_before_discount > 0 else 0.0
    settings = db.query(SettingsDB).first()
    vat_rate = 0.0
    items = []
    for item in inv.items:
        returned_qty = returned_map.get(item.id, 0.0)
        remaining_qty = max((item.quantity or 0.0) - returned_qty, 0.0)
        line_value = (item.quantity or 0.0) * (item.price_at_sale or 0.0)
        items.append({
            "invoice_item_id": item.id,
            "product_id": item.product_id,
            "product_name": item.product.name if item.product else "صنف محذوف",
            "quantity": item.quantity or 0.0,
            "sold_quantity": item.quantity or 0.0,
            "returned_quantity": returned_qty,
            "remaining_quantity": remaining_qty,
            "price_at_sale": item.price_at_sale or 0.0,
            "cost_at_sale": item.cost_at_sale or 0.0,
            "line_value": line_value,
        })
    return {
        "uuid": inv.uuid,
        "invoice_number": ensure_invoice_number(inv),
        "total_amount": inv.total_amount or 0.0,
        "vat_amount": inv.vat_amount or 0.0,
        "discount_amount": inv.discount_amount or 0.0,
        "subtotal_before_discount": subtotal_before_discount,
        "net_before_vat": net_before_vat,
        "net_invoice": inv.total_amount or 0.0,
        "payment_method": normalize_payment_method(inv.payment_method),
        "payment_method_label": payment_method_label(inv.payment_method),
        "timestamp": inv.timestamp.isoformat(),
        "customer_id": inv.customer_id,
        "customer_name": inv.customer.name if inv.customer else "عميل نقدي",
        "cashier_name": inv.cashier_name or "-",
        "vat_rate": vat_rate,
        "discount_ratio": discount_ratio,
        "items": items
    }


# ==========================================
# 6.1 بيانات افتراضية آمنة لنسخة Release Candidate
# ==========================================
SEED_DEMO_DATA = False
OPEN_DEMO_SHIFT = False


def _get_or_create_account(db: Session, code: str, name: str, account_type: str, parent_code: Optional[str] = None) -> AccountDB:
    row = db.query(AccountDB).filter(AccountDB.code == code).first()
    if row:
        if not row.name:
            row.name = name
        if not row.account_type:
            row.account_type = account_type
        return row
    parent_id = None
    if parent_code:
        parent = db.query(AccountDB).filter(AccountDB.code == parent_code).first()
        parent_id = parent.id if parent else None
    row = AccountDB(code=code, name=name, account_type=account_type, parent_id=parent_id, is_active=True)
    db.add(row)
    db.flush()
    return row


def _get_or_create_cost_center(db: Session, code: str, name: str) -> CostCenterDB:
    row = db.query(CostCenterDB).filter(CostCenterDB.code == code).first()
    if row:
        return row
    row = CostCenterDB(code=code, name=name, is_active=True)
    db.add(row)
    db.flush()
    return row


def seed_release_candidate_data(open_demo_shift: bool = OPEN_DEMO_SHIFT) -> None:
    """Seeds safe demo/master data once. It never deletes old data and avoids duplicates."""
    db = SessionLocal()
    try:
        settings = get_or_create_settings(db)
        settings.company_name = settings.company_name or "بوتيك الورد الجميل"
        settings.tax_number = ""
        settings.vat_rate = 0.0
        settings.receipt_header = settings.receipt_header or "نهديك أجمل الزهور"
        settings.receipt_footer = settings.receipt_footer or "شكراً لزيارتكم لبوتيك الورد"

        # دليل الحسابات الأساسي
        acc_assets = _get_or_create_account(db, "1000", "الأصول", "Asset")
        acc_cash = _get_or_create_account(db, "1010", "الصندوق", "Asset", "1000")
        acc_mada = _get_or_create_account(db, "1020", "البنك / مدى", "Asset", "1000")
        acc_ar = _get_or_create_account(db, "1030", "ذمم العملاء", "Asset", "1000")
        acc_inventory = _get_or_create_account(db, "1200", "المخزون", "Asset", "1000")
        acc_liabilities = _get_or_create_account(db, "2000", "الخصوم", "Liability")
        acc_vat = None
        _get_or_create_account(db, "2020", "ذمم الموردين", "Liability", "2000")
        _get_or_create_account(db, "3000", "حقوق الملكية", "Equity")
        acc_sales = _get_or_create_account(db, "4000", "إيرادات المبيعات", "Income")
        acc_cogs = _get_or_create_account(db, "5000", "تكلفة البضاعة المباعة", "Expense")
        _get_or_create_account(db, "6000", "مصروفات تشغيلية", "Expense")
        _get_or_create_account(db, "6100", "الرواتب والأجور", "Expense", "6000")
        _get_or_create_account(db, "6200", "التوالف والخسائر", "Expense", "6000")

        _get_or_create_cost_center(db, "MAIN", "المركز الرئيسي")
        _get_or_create_cost_center(db, "POS", "نقطة البيع")
        _get_or_create_cost_center(db, "WH", "المخزون والمشتريات")

        fin = db.query(FinancialSettingDB).first()
        if not fin:
            fin = FinancialSettingDB()
            db.add(fin)
            db.flush()
        fin.cash_account_id = fin.cash_account_id or acc_cash.id
        fin.mada_account_id = fin.mada_account_id or acc_mada.id
        fin.customer_receivables_account_id = fin.customer_receivables_account_id or acc_ar.id
        fin.sales_account_id = fin.sales_account_id or acc_sales.id
        fin.inventory_account_id = fin.inventory_account_id or acc_inventory.id
        fin.cogs_account_id = fin.cogs_account_id or acc_cogs.id
        fin.vat_payable_account_id = None

        # مستخدمون افتراضيون
        default_users = [
            {"name": "مدير النظام", "pin_code": "1234", "role": "Admin"},
            {"name": "كاشير تجريبي", "pin_code": "1111", "role": "Cashier"},
        ]
        for u in default_users:
            if not db.query(UserDB).filter(UserDB.pin_code == u["pin_code"]).first():
                db.add(UserDB(**u))

        # عملاء افتراضيون
        default_customers = [
            ("عميل نقدي", "0500000000"),
            ("شركة الندى للهدايا", "0551112222"),
            ("مؤسسة الزهور الحديثة", "0553334444"),
        ]
        for name, phone in default_customers:
            if not db.query(CustomerDB).filter(CustomerDB.name == name).first():
                db.add(CustomerDB(name=name, phone=phone, points=0, balance=0.0))

        # موردون افتراضيون
        default_suppliers = [
            ("مورد الورود الطازجة", "0541112222", "Fresh Flowers Co"),
            ("مورد التغليف والهدايا", "0543334444", "Gift Pack Trading"),
            ("مشتل الخليج", "0545556666", "Gulf Nursery"),
        ]
        for name, phone, company in default_suppliers:
            if not db.query(SupplierDB).filter(SupplierDB.name == name).first():
                db.add(SupplierDB(name=name, phone=phone, company=company, balance=0.0))

        db.flush()

        # أصناف افتراضية مناسبة للتجربة
        default_products = [
            {"barcode": "100001", "name": "باقة ورد أحمر", "category": "باقات", "price": 120.0, "cost_price": 65.0, "uom": "باقة", "stock_quantity": 40.0, "is_taxable": False},
            {"barcode": "100002", "name": "باقة ورد أبيض", "category": "باقات", "price": 95.0, "cost_price": 50.0, "uom": "باقة", "stock_quantity": 35.0, "is_taxable": False},
            {"barcode": "100003", "name": "ورد جوري مفرد", "category": "ورد مفرد", "price": 12.0, "cost_price": 5.0, "uom": "حبة", "stock_quantity": 250.0, "is_taxable": False},
            {"barcode": "100004", "name": "علبة شوكولاتة صغيرة", "category": "هدايا", "price": 45.0, "cost_price": 24.0, "uom": "علبة", "stock_quantity": 80.0, "is_taxable": False},
            {"barcode": "100005", "name": "تغليف فاخر", "category": "خدمات", "price": 25.0, "cost_price": 6.0, "uom": "خدمة", "stock_quantity": 500.0, "is_taxable": False},
            {"barcode": "100006", "name": "مزهرية زجاجية", "category": "إكسسوارات", "price": 70.0, "cost_price": 38.0, "uom": "حبة", "stock_quantity": 45.0, "is_taxable": False},
        ]
        for prod in default_products:
            row = db.query(ProductDB).filter(ProductDB.barcode == prod["barcode"]).first()
            if not row:
                db.add(ProductDB(**prod))
            else:
                row.is_active = True
                if row.stock_quantity is None:
                    row.stock_quantity = prod["stock_quantity"]

        # موظفون افتراضيون
        default_employees = [
            ("أحمد الكاشير", "0561112222", 3500.0),
            ("سارة المبيعات", "0563334444", 4200.0),
        ]
        for name, phone, salary in default_employees:
            if not db.query(EmployeeDB).filter(EmployeeDB.name == name).first():
                db.add(EmployeeDB(name=name, phone=phone, base_salary=salary, is_active=True))

        db.flush()

        # عملية شراء تجريبية آمنة واحدة حتى تظهر تقارير المشتريات والموردين مباشرة
        if db.query(PurchaseDB).count() == 0:
            supplier = db.query(SupplierDB).filter(SupplierDB.name == "مورد الورود الطازجة").first()
            products = db.query(ProductDB).filter(ProductDB.barcode.in_(["100001", "100002", "100003"])).all()
            if supplier and products:
                ts = get_utc_now()
                po = PurchaseDB(
                    uuid="PO-DEMO-1001",
                    supplier_id=supplier.id,
                    total_amount=0.0,
                    payment_method="Credit",
                    payment_status="Partial",
                    paid_amount=1500.0,
                    due_amount=0.0,
                    timestamp=ts,
                )
                db.add(po)
                db.flush()
                total = 0.0
                for product in products:
                    qty = 10.0 if product.barcode != "100003" else 100.0
                    cost = float(product.cost_price or 0.0)
                    total += qty * cost
                    db.add(PurchaseItemDB(purchase_id=po.id, product_id=product.id, quantity=qty, cost_price=cost))
                    product.stock_quantity = float(product.stock_quantity or 0.0) + qty
                po.total_amount = total
                po.paid_amount = min(po.paid_amount or 0.0, total)
                po.due_amount = max(total - po.paid_amount, 0.0)
                refresh_purchase_payment_status(po)
                if po.due_amount > 0:
                    add_supplier_ledger_entry(
                        db, supplier, movement_type="CreditPurchase", debit=po.due_amount, credit=0.0,
                        purchase_id=po.id, payment_method="Credit", notes="رصيد شراء تجريبي آجل"
                    )

        if open_demo_shift and not db.query(ShiftDB).filter(ShiftDB.status == "Open").first():
            db.add(ShiftDB(cashier_name="مدير النظام", status="Open"))

        db.commit()
    except Exception as exc:
        db.rollback()
        print(f"⚠️ Demo seed skipped: {exc}")
    finally:
        db.close()


if SEED_DEMO_DATA:
    seed_release_candidate_data()

@app.post("/api/pos/auth")
async def login_user(req: LoginRequest, db: Session = Depends(get_db)):
    user = db.query(UserDB).filter(UserDB.pin_code == req.pin_code).first()
    if not user:
        if req.pin_code == "1234" and db.query(UserDB).count() == 0:
            fallback_user = UserDB(name="مدير النظام", pin_code="1234", role="Admin")
            db.add(fallback_user); db.commit()
            return {"name": fallback_user.name, "role": fallback_user.role}
        raise HTTPException(401, "رمز الدخول غير صحيح")
    return {"name": user.name, "role": user.role}

@app.get("/api/pos/users")
async def get_users(db: Session = Depends(get_db)):
    return [{"id": u.id, "name": u.name, "role": u.role} for u in db.query(UserDB).all()]

@app.post("/api/pos/users")
async def create_user(req: UserCreate, db: Session = Depends(get_db)):
    if db.query(UserDB).filter(UserDB.pin_code == req.pin_code).first(): raise HTTPException(400, "رمز الدخول مستخدم مسبقاً")
    db.add(UserDB(name=req.name, pin_code=req.pin_code, role=req.role)); db.commit()
    return {"message": "تم إضافة المستخدم"}

@app.get("/api/pos/settings")
async def get_settings(db: Session = Depends(get_db)):
    settings = get_or_create_settings(db)
    payload = {"company_name": settings.company_name, "receipt_header": settings.receipt_header, "receipt_footer": settings.receipt_footer, "allow_negative_stock": bool(settings.allow_negative_stock), "tax_number": "", "vat_rate": 0.0}
    db.commit()
    return payload

@app.post("/api/pos/settings")
async def update_settings(req: SettingsUpdate, db: Session = Depends(get_db)):
    settings = db.query(SettingsDB).first()
    if not settings:
        settings = SettingsDB()
        db.add(settings)
    settings.company_name = req.company_name; settings.tax_number = ""; settings.vat_rate = 0.0; settings.receipt_header = req.receipt_header; settings.receipt_footer = req.receipt_footer; settings.allow_negative_stock = req.allow_negative_stock
    db.commit()
    return {"message": "تم تحديث الإعدادات"}

def _clean_category_name(name: Optional[str]) -> str:
    cleaned = (name or "").strip()
    return cleaned or "عام"

def _product_payload(p: ProductDB) -> dict:
    return {
        "id": p.id,
        "name": p.name,
        "category": p.category or "عام",
        "barcode": p.barcode,
        "price": float(p.price or 0),
        "cost_price": float(p.cost_price or 0),
        "uom": p.uom or "حبة",
        "stock_quantity": float(p.stock_quantity or 0),
        "is_taxable": bool(p.is_taxable),
        "is_active": bool(p.is_active),
        "visibility_label": "ظاهر" if p.is_active else "مخفي",
    }

def _ensure_category(db: Session, name: str, active: bool = True) -> CategoryDB:
    cat_name = _clean_category_name(name)
    cat = db.query(CategoryDB).filter(func.lower(CategoryDB.name) == cat_name.lower()).first()
    if not cat:
        max_order = db.query(func.max(CategoryDB.sort_order)).scalar() or 0
        cat = CategoryDB(name=cat_name, sort_order=max_order + 10, is_active=active)
        db.add(cat)
        db.flush()
    return cat

def _category_payload(db: Session, cat: CategoryDB) -> dict:
    total = db.query(func.count(ProductDB.id)).filter(ProductDB.category == cat.name).scalar() or 0
    active = db.query(func.count(ProductDB.id)).filter(ProductDB.category == cat.name, ProductDB.is_active == True).scalar() or 0
    return {
        "id": cat.id,
        "name": cat.name,
        "description": cat.description,
        "sort_order": cat.sort_order or 0,
        "is_active": bool(cat.is_active),
        "product_count": int(total),
        "active_product_count": int(active),
        "hidden_product_count": int(total - active),
    }

@app.get("/api/pos/categories")
async def get_categories(include_inactive: bool = False, db: Session = Depends(get_db)):
    query = db.query(CategoryDB).order_by(CategoryDB.sort_order.asc(), CategoryDB.name.asc())
    if not include_inactive:
        query = query.filter(CategoryDB.is_active == True)
    cats = [c.name for c in query.all() if c.name]
    # توافق مع قواعد قديمة تحتوي أصنافاً بتصنيفات غير موجودة في جدول الأقسام.
    if include_inactive:
        product_cats = db.query(ProductDB.category).filter(ProductDB.category.isnot(None)).distinct().all()
    else:
        hidden_names = [c.name for c in db.query(CategoryDB).filter(CategoryDB.is_active == False).all()]
        product_query = db.query(ProductDB.category).filter(ProductDB.is_active == True, ProductDB.category.isnot(None))
        if hidden_names:
            product_query = product_query.filter(~ProductDB.category.in_(hidden_names))
        product_cats = product_query.distinct().all()
    for c in product_cats:
        name = _clean_category_name(c[0])
        if name not in cats:
            cats.append(name)
    if not cats:
        cats = ["عام"]
    return cats

@app.get("/api/pos/categories/full")
async def get_categories_full(include_inactive: bool = True, db: Session = Depends(get_db)):
    # إدخال أي تصنيف موجود في المنتجات ولم يتم تسجيله بعد.
    for row in db.query(ProductDB.category).filter(ProductDB.category.isnot(None)).distinct().all():
        _ensure_category(db, row[0])
    db.commit()
    query = db.query(CategoryDB).order_by(CategoryDB.sort_order.asc(), CategoryDB.name.asc())
    if not include_inactive:
        query = query.filter(CategoryDB.is_active == True)
    return [_category_payload(db, c) for c in query.all()]

@app.post("/api/pos/categories")
async def create_category(req: CategoryCreate, db: Session = Depends(get_db)):
    name = _clean_category_name(req.name)
    if db.query(CategoryDB).filter(func.lower(CategoryDB.name) == name.lower()).first():
        raise HTTPException(400, "هذا القسم موجود مسبقاً")
    cat = CategoryDB(name=name, description=req.description, sort_order=req.sort_order, is_active=req.is_active, created_at=get_utc_now(), updated_at=get_utc_now())
    db.add(cat); db.commit(); db.refresh(cat)
    asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return _category_payload(db, cat)

@app.put("/api/pos/categories/{cat_id}")
async def update_category(cat_id: int, req: CategoryUpdate, db: Session = Depends(get_db)):
    cat = db.query(CategoryDB).filter(CategoryDB.id == cat_id).first()
    if not cat: raise HTTPException(404, "القسم غير موجود")
    new_name = _clean_category_name(req.name)
    duplicate = db.query(CategoryDB).filter(func.lower(CategoryDB.name) == new_name.lower(), CategoryDB.id != cat_id).first()
    if duplicate: raise HTTPException(400, "اسم القسم مستخدم مسبقاً")
    old_name = cat.name
    cat.name = new_name; cat.description = req.description; cat.sort_order = req.sort_order; cat.is_active = req.is_active; cat.updated_at = get_utc_now()
    if old_name != new_name:
        db.query(ProductDB).filter(ProductDB.category == old_name).update({ProductDB.category: new_name}, synchronize_session=False)
    db.commit(); db.refresh(cat)
    asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return _category_payload(db, cat)

@app.post("/api/pos/categories/{cat_id}/visibility")
async def set_category_visibility(cat_id: int, req: CategoryVisibilityUpdate, db: Session = Depends(get_db)):
    cat = db.query(CategoryDB).filter(CategoryDB.id == cat_id).first()
    if not cat: raise HTTPException(404, "القسم غير موجود")
    new_state = (not cat.is_active) if req.is_active is None else bool(req.is_active)
    if not new_state:
        active_count = db.query(func.count(CategoryDB.id)).filter(CategoryDB.is_active == True).scalar() or 0
        if active_count <= 1 and cat.is_active:
            raise HTTPException(400, "لا يمكن إخفاء آخر قسم ظاهر")
    cat.is_active = new_state; cat.updated_at = get_utc_now()
    db.commit(); db.refresh(cat)
    asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "تم تحديث حالة القسم", "category": _category_payload(db, cat)}

@app.delete("/api/pos/categories/{cat_id}")
async def delete_category(cat_id: int, db: Session = Depends(get_db)):
    # حذف آمن = إخفاء، حتى لا تتأثر الفواتير والتقارير القديمة.
    return await set_category_visibility(cat_id, CategoryVisibilityUpdate(is_active=False), db)

@app.get("/api/pos/search")
async def search_products(q: str = "", category: str = "الكل", limit: int = 100, status: str = "active", include_inactive: bool = False, db: Session = Depends(get_db)):
    status = (status or "active").lower()
    query = db.query(ProductDB)
    if include_inactive:
        status = "all"
    if status == "active":
        query = query.filter(ProductDB.is_active == True)
        hidden_cats = [c.name for c in db.query(CategoryDB).filter(CategoryDB.is_active == False).all()]
        if hidden_cats:
            query = query.filter(~ProductDB.category.in_(hidden_cats))
    elif status == "hidden":
        query = query.filter(ProductDB.is_active == False)
    elif status != "all":
        query = query.filter(ProductDB.is_active == True)
    if category != "الكل":
        query = query.filter(ProductDB.category == category)
    if q:
        exact = query.filter(ProductDB.barcode == q).first()
        if exact:
            return {"total_count": 1, "products": [_product_payload(exact)]}
        like = f"%{q}%"
        query = query.filter((ProductDB.name.like(like)) | (ProductDB.barcode.like(like)))
    query = query.order_by(ProductDB.is_active.desc(), ProductDB.name.asc())
    return {"total_count": query.count(), "products": [_product_payload(p) for p in query.limit(min(max(limit, 1), 1000)).all()]}

@app.post("/api/pos/products")
async def create_product(prod: ProductCreate, db: Session = Depends(get_db)):
    prod.category = _clean_category_name(prod.category)
    if prod.barcode and db.query(ProductDB).filter(ProductDB.barcode == prod.barcode).first():
        raise HTTPException(400, "الباركود مستخدم مسبقاً حتى لو كان الصنف مخفياً.")
    _ensure_category(db, prod.category)
    new_prod = ProductDB(**prod.model_dump(), is_active=True)
    db.add(new_prod); db.commit()
    asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "Success", "id": new_prod.id}

@app.put("/api/pos/products/{prod_id}")
async def update_product(prod_id: int, prod: ProductCreate, db: Session = Depends(get_db)):
    db_prod = db.query(ProductDB).filter(ProductDB.id == prod_id).first()
    if not db_prod: raise HTTPException(404, "الصنف غير موجود")
    prod.category = _clean_category_name(prod.category)
    if prod.barcode and prod.barcode != db_prod.barcode and db.query(ProductDB).filter(ProductDB.barcode == prod.barcode, ProductDB.id != prod_id).first():
        raise HTTPException(400, "الباركود مستخدم لصنف آخر.")
    _ensure_category(db, prod.category)
    for key, value in prod.model_dump().items(): setattr(db_prod, key, value)
    db.commit(); asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "تم التعديل"}

@app.post("/api/pos/products/{prod_id}/visibility")
async def set_product_visibility(prod_id: int, req: ProductVisibilityUpdate, db: Session = Depends(get_db)):
    db_prod = db.query(ProductDB).filter(ProductDB.id == prod_id).first()
    if not db_prod: raise HTTPException(404, "الصنف غير موجود")
    new_state = (not bool(db_prod.is_active)) if req.is_active is None else bool(req.is_active)
    db_prod.is_active = new_state
    db.commit(); asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "تم إظهار الصنف" if new_state else "تم إخفاء الصنف", "is_active": new_state}

@app.post("/api/pos/products/{prod_id}/toggle")
async def toggle_product_visibility(prod_id: int, db: Session = Depends(get_db)):
    return await set_product_visibility(prod_id, ProductVisibilityUpdate(is_active=None), db)

@app.delete("/api/pos/products/{prod_id}")
async def delete_product(prod_id: int, db: Session = Depends(get_db)):
    db_prod = db.query(ProductDB).filter(ProductDB.id == prod_id).first()
    if db_prod:
        db_prod.is_active = False; db.commit(); asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "تم إخفاء الصنف"}

@app.post("/api/pos/inventory/adjust")
async def adjust_inventory(req: InventoryAdjustReq, db: Session = Depends(get_db)):
    prod = db.query(ProductDB).with_for_update().filter(ProductDB.id == req.product_id).first()
    if not prod:
        raise HTTPException(404, "الصنف غير موجود")
    if req.quantity < 0:
        raise HTTPException(400, "الكمية غير صحيحة")

    old_qty = float(prod.stock_quantity or 0.0)
    action = (req.type or "Count").strip()
    qty = float(req.quantity or 0.0)

    if action == "Damage":
        if qty > old_qty:
            raise HTTPException(400, "كمية التالف أكبر من المخزون المتاح")
        prod.stock_quantity = old_qty - qty
        movement_type, qty_in, qty_out = "Damage", 0.0, qty
    elif action == "Subtract":
        if qty > old_qty:
            raise HTTPException(400, "الكمية المصروفة أكبر من المخزون المتاح")
        prod.stock_quantity = old_qty - qty
        movement_type, qty_in, qty_out = "Adjustment", 0.0, qty
    elif action == "Add":
        prod.stock_quantity = old_qty + qty
        movement_type, qty_in, qty_out = "Adjustment", qty, 0.0
    elif action == "OpeningBalance":
        prod.opening_stock = qty
        prod.stock_quantity = qty
        movement_type, qty_in, qty_out = "OpeningBalance", max(qty - old_qty, 0.0), max(old_qty - qty, 0.0)
    else:  # Count
        prod.stock_quantity = qty
        movement_type, qty_in, qty_out = "StockCount", max(qty - old_qty, 0.0), max(old_qty - qty, 0.0)

    adj = InventoryAdjustmentDB(
        product_id=prod.id,
        adjustment_type=action,
        old_qty=old_qty,
        new_qty=prod.stock_quantity,
        cost_price=prod.cost_price or 0.0,
        notes=req.notes,
    )
    db.add(adj)
    db.flush()
    record_inventory_movement(
        db, prod, movement_type=movement_type, qty_in=qty_in, qty_out=qty_out,
        balance_before=old_qty, balance_after=prod.stock_quantity,
        source_type="InventoryAdjustment", source_id=adj.id, notes=req.notes,
    )
    db.commit()
    asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
    return {"message": "تم تسجيل الحركة بنجاح", "old_qty": old_qty, "new_qty": prod.stock_quantity}

@app.get("/api/pos/inventory/summary")
async def inventory_summary(db: Session = Depends(get_db)):
    products = db.query(ProductDB).all()
    active = [p for p in products if p.is_active]
    total_cost_value = sum(max(p.stock_quantity or 0.0, 0.0) * (p.cost_price or 0.0) for p in active)
    total_sale_value = sum(max(p.stock_quantity or 0.0, 0.0) * (p.price or 0.0) for p in active)
    low_stock = [p for p in active if (p.low_stock_level or 0.0) > 0 and (p.stock_quantity or 0.0) <= (p.low_stock_level or 0.0)]
    out_stock = [p for p in active if (p.stock_quantity or 0.0) <= 0]
    return {
        "total_products": len(products),
        "active_products": len(active),
        "hidden_products": len(products) - len(active),
        "total_cost_value": total_cost_value,
        "total_sale_value": total_sale_value,
        "low_stock_count": len(low_stock),
        "out_stock_count": len(out_stock),
        "low_stock_items": [{"id": p.id, "name": p.name, "category": p.category, "qty": p.stock_quantity or 0.0, "low_stock_level": p.low_stock_level or 0.0} for p in low_stock[:50]],
        "out_stock_items": [{"id": p.id, "name": p.name, "category": p.category, "qty": p.stock_quantity or 0.0} for p in out_stock[:50]],
    }

@app.get("/api/pos/inventory/movements")
async def inventory_movements(product_id: Optional[int] = None, movement_type: str = "", page: int = 1, page_size: int = 50, db: Session = Depends(get_db)):
    page = max(page, 1); page_size = min(max(page_size, 1), 200)
    q = db.query(InventoryMovementDB).options(joinedload(InventoryMovementDB.product))
    if product_id:
        q = q.filter(InventoryMovementDB.product_id == product_id)
    if movement_type:
        q = q.filter(InventoryMovementDB.movement_type == movement_type)
    total = q.count()
    rows = q.order_by(desc(InventoryMovementDB.timestamp), desc(InventoryMovementDB.id)).offset((page - 1) * page_size).limit(page_size).all()
    return {
        "page": page, "page_size": page_size, "total": total,
        "items": [{
            "id": r.id,
            "timestamp": r.timestamp.isoformat(),
            "product_id": r.product_id,
            "product_name": r.product.name if r.product else "صنف محذوف",
            "movement_type": r.movement_type,
            "source_type": r.source_type,
            "source_id": r.source_id,
            "qty_in": r.qty_in or 0.0,
            "qty_out": r.qty_out or 0.0,
            "balance_before": r.balance_before or 0.0,
            "balance_after": r.balance_after or 0.0,
            "unit_cost": r.unit_cost or 0.0,
            "unit_price": r.unit_price or 0.0,
            "notes": r.notes,
        } for r in rows]
    }

@app.put("/api/pos/products/{prod_id}/stock-levels")
async def update_product_stock_levels(prod_id: int, req: ProductStockLevelsReq, db: Session = Depends(get_db)):
    product = db.query(ProductDB).filter(ProductDB.id == prod_id).first()
    if not product:
        raise HTTPException(404, "الصنف غير موجود")
    if req.low_stock_level < 0 or req.max_stock_level < 0:
        raise HTTPException(400, "الحدود لا تقبل قيمة سالبة")
    product.low_stock_level = req.low_stock_level
    product.max_stock_level = req.max_stock_level
    db.commit()
    return {"message": "تم تحديث حدود المخزون", "id": product.id, "low_stock_level": product.low_stock_level, "max_stock_level": product.max_stock_level}


@app.post("/api/pos/quotations")
async def create_quotation(req: QuotationCreateReq, db: Session = Depends(get_db)):
    if not req.items: raise HTTPException(400, "لا توجد أصناف")
    ts = get_utc_now()
    q_uuid = ts.strftime("7%y%m%d%H%M%S") + str(random.randint(10, 99))
    quotation = QuotationDB(uuid=q_uuid, customer_id=req.customer_id, customer_name=req.customer_name, total_amount=req.total_amount)
    db.add(quotation)
    db.flush()
    for item in req.items:
        db.add(QuotationItemDB(quotation_id=quotation.id, product_id=item.product_id, product_name=item.name, quantity=item.quantity, price=item.price, cost_price=item.cost_price))
    db.commit()
    return {"message": "تم حفظ عرض السعر", "uuid": q_uuid}

@app.get("/api/pos/quotations")
async def get_quotations(db: Session = Depends(get_db)):
    quots = db.query(QuotationDB).order_by(desc(QuotationDB.timestamp)).all()
    return [{"id": q.id, "uuid": q.uuid, "customer_name": q.customer_name, "total_amount": q.total_amount, "timestamp": q.timestamp.isoformat(), "items": [{"product_id": i.product_id, "name": i.product_name, "quantity": i.quantity, "price": i.price, "cost_price": i.cost_price} for i in q.items]} for q in quots]

@app.delete("/api/pos/quotations/{q_id}")
async def delete_quotation(q_id: int, db: Session = Depends(get_db)):
    q = db.query(QuotationDB).filter(QuotationDB.id == q_id).first()
    if q: db.delete(q); db.commit()
    return {"message": "تم حذف عرض السعر"}

@app.post("/api/pos/checkout")
async def checkout(req: CheckoutRequest, db: Session = Depends(get_db)):
    if not req.items:
        raise HTTPException(400, "السلة فارغة")
    shift = db.query(ShiftDB).filter(ShiftDB.status == "Open").first()
    if not shift:
        raise HTTPException(400, "لا توجد وردية مفتوحة.")
    
    settings = db.query(SettingsDB).first()
    fin_settings = db.query(FinancialSettingDB).first()
    allow_neg = settings.allow_negative_stock if settings else False
    payment_method = normalize_payment_method(req.payment_method)
    if payment_method == "Credit" and not req.customer_id:
        raise HTTPException(400, "البيع الآجل يتطلب اختيار عميل")
    
    company_name = settings.company_name if settings else "محل ورد"
    tax_number = ""
    vat_rate = 0.0

    subtotal_before_discount = 0.0
    total_cogs = 0.0
    db_items = []
    
    try:
        for item in req.items:
            if item.quantity <= 0:
                continue
            prod = db.query(ProductDB).with_for_update().filter(ProductDB.id == item.product_id, ProductDB.is_active == True).first()
            if not prod:
                raise ValueError("الصنف غير موجود أو موقوف")
            if not allow_neg and prod.stock_quantity < item.quantity:
                raise ValueError(f"المخزون لا يكفي لـ {prod.name}")
            old_stock_qty = float(prod.stock_quantity or 0.0)
            prod.stock_quantity = old_stock_qty - item.quantity
            record_inventory_movement(
                db, prod, movement_type="Sale", qty_in=0.0, qty_out=item.quantity,
                balance_before=old_stock_qty, balance_after=prod.stock_quantity,
                source_type="Invoice", source_id=None, unit_cost=prod.cost_price, unit_price=item.price,
                notes="بيع من نقطة البيع"
            )
            item_total = item.price * item.quantity
            subtotal_before_discount += item_total
            total_cogs += (prod.cost_price * item.quantity)
            db_items.append(InvoiceItemDB(product_id=prod.id, quantity=item.quantity, price_at_sale=item.price, cost_at_sale=prod.cost_price))

        if subtotal_before_discount <= 0:
            raise ValueError("السلة فارغة")
        if req.discount_amount < 0:
            raise ValueError("مبلغ الخصم غير صحيح")
        if req.discount_amount > subtotal_before_discount:
            raise ValueError("مبلغ الخصم أكبر من إجمالي الفاتورة")
            
        net_subtotal = subtotal_before_discount - req.discount_amount
        vat_amount = 0.0
        total = net_subtotal
        paid_amount = total if payment_method != "Credit" else float(req.paid_amount or 0.0)
        if payment_method == "Credit" and paid_amount > total:
            raise ValueError("المبلغ المدفوع أكبر من قيمة الفاتورة")
        due_amount = max(total - paid_amount, 0.0)
        payment_status = "Paid" if due_amount <= 0.0001 else ("Partial" if paid_amount > 0 else "Unpaid")

        if payment_method == "Credit":
            customer_for_limit = db.query(CustomerDB).with_for_update().filter(CustomerDB.id == req.customer_id, CustomerDB.is_active == True).first()
            if not customer_for_limit:
                raise ValueError("العميل غير موجود أو موقوف")
            credit_limit = float(customer_for_limit.credit_limit or 0.0)
            if credit_limit > 0 and (float(customer_for_limit.balance or 0.0) + due_amount) > credit_limit:
                raise ValueError(f"تجاوز حد الائتمان للعميل. الحد: {credit_limit:.2f}، الرصيد الحالي: {float(customer_for_limit.balance or 0.0):.2f}")

        ts = get_utc_now()
        invoice_uuid = str(uuid.uuid4())
        qr = ""

        inv = InvoiceDB(
            uuid=invoice_uuid,
            invoice_hash=generate_invoice_xml_hash({"uuid": invoice_uuid, "total": total}),
            total_amount=total,
            total_cost=total_cogs,
            vat_amount=vat_amount,
            discount_amount=req.discount_amount,
            payment_method=payment_method,
            payment_status=payment_status,
            paid_amount=paid_amount,
            due_amount=due_amount,
            timestamp=ts,
            qr_code_base64=qr,
            customer_id=req.customer_id,
            cashier_name=shift.cashier_name
        )
        db.add(inv)
        db.flush()
        assign_invoice_number(db, inv)
        db.flush()
        
        for db_item in db_items:
            db_item.invoice_id = inv.id
            db.add(db_item)

        if fin_settings:
            journal = JournalEntryDB(reference=f"INV-{inv.invoice_number}", description=f"مبيعات فاتورة رقم {inv.invoice_number}", source_document=inv.uuid)
            db.add(journal)
            db.flush()
            payment_acc = payment_account_id(fin_settings, payment_method)
            j_items = [
                JournalItemDB(entry_id=journal.id, account_id=payment_acc, debit=total, credit=0.0, description="تحصيل/ذمم مبيعات"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.sales_account_id, debit=0.0, credit=net_subtotal, description="إيراد مبيعات صافي"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.cogs_account_id, debit=total_cogs, credit=0.0, description="تكلفة المبيعات"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.inventory_account_id, debit=0.0, credit=total_cogs, description="سحب من المخزون")
            ]
            db.add_all([ji for ji in j_items if ji.account_id is not None])
            inv.journal_entry_id = journal.id

        if req.customer_id:
            customer = db.query(CustomerDB).with_for_update().filter(CustomerDB.id == req.customer_id).first()
            if customer:
                customer.points += int(total // 10)
                customer.last_purchase_at = ts
                if payment_method == "Credit":
                    customer.balance = (customer.balance or 0.0) + due_amount
                    db.add(CustomerLedgerDB(
                        customer_id=customer.id,
                        invoice_id=inv.id,
                        movement_type="CreditSale",
                        debit=due_amount,
                        credit=0.0,
                        balance_after=customer.balance,
                        payment_method=payment_method,
                        notes=f"بيع آجل فاتورة {inv.invoice_number}",
                        timestamp=ts
                    ))

        db.commit()
        asyncio.create_task(manager.broadcast(json.dumps({"type": "SALE_EVENT", "invoice_id": inv.id, "invoice_number": inv.invoice_number, "amount": total})))
        
        return {
            "uuid": inv.uuid,
            "invoice_number": inv.invoice_number,
            "total_amount": total,
            "vat_amount": vat_amount,
            "discount": req.discount_amount,
            "subtotal": subtotal_before_discount,
            "net_before_vat": net_subtotal,
            "payment_method": payment_method,
            "payment_method_label": payment_method_label(payment_method),
            "payment_status": payment_status,
            "paid_amount": paid_amount,
            "due_amount": due_amount,
            "timestamp": ts.isoformat(),
            "qr_code": qr,
            "cashier_name": shift.cashier_name,
            "company": company_name,
            "tax_no": tax_number,
            "header": settings.receipt_header if settings else "",
            "footer": settings.receipt_footer if settings else ""
        }
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/api/pos/shift/status")
async def get_shift_status(db: Session = Depends(get_db)):
    shift = db.query(ShiftDB).filter(ShiftDB.status == "Open").first()
    if shift:
        invoices = db.query(InvoiceDB.payment_method, func.coalesce(func.sum(InvoiceDB.total_amount), 0.0)).filter(InvoiceDB.timestamp >= shift.start_time).group_by(InvoiceDB.payment_method).all()
        returns = db.query(ReturnDB.payment_method, func.coalesce(func.sum(ReturnDB.total_returned), 0.0)).filter(ReturnDB.timestamp >= shift.start_time).group_by(ReturnDB.payment_method).all()
        total_expenses = db.query(func.coalesce(func.sum(ExpenseDB.amount), 0.0)).filter(ExpenseDB.shift_id == shift.id).scalar() or 0.0
        sales_by_method = {normalize_payment_method(m): float(v or 0.0) for m, v in invoices}
        returns_by_method = {normalize_payment_method(m): float(v or 0.0) for m, v in returns}
        cash_sales = sales_by_method.get('Cash', 0.0)
        cash_returns = returns_by_method.get('Cash', 0.0)
        
        return {"status": "Open", "id": shift.id, "start_time": shift.start_time.isoformat(), "cashier_name": shift.cashier_name, "expected_cash": (cash_sales - cash_returns) - total_expenses}
    return {"status": "Closed"}

@app.post("/api/pos/shift/open")
async def open_shift(req: dict, db: Session = Depends(get_db)):
    if db.query(ShiftDB).filter(ShiftDB.status == "Open").first(): raise HTTPException(400, "وردية مفتوحة مسبقاً")
    db.add(ShiftDB(cashier_name=req.get("cashier_name", "Unknown"))); db.commit()
    return {"message": "Success"}

@app.post("/api/pos/shift/expense")
async def add_expense(req: ExpenseCreate, db: Session = Depends(get_db)):
    shift = db.query(ShiftDB).filter(ShiftDB.status == "Open").first()
    if not shift: raise HTTPException(400, "لا توجد وردية مفتوحة")
    db.add(ExpenseDB(shift_id=shift.id, amount=req.amount, reason=req.reason)); db.commit()
    return {"message": "تم سحب المصروف"}

@app.post("/api/pos/shift/close")
async def close_shift(req: CloseShiftRequest, db: Session = Depends(get_db)):
    shift = db.query(ShiftDB).filter(ShiftDB.status == "Open").first()
    if not shift: raise HTTPException(400, "لا توجد وردية مفتوحة")
    
    invoice_rows = db.query(InvoiceDB.payment_method, func.coalesce(func.sum(InvoiceDB.total_amount), 0.0)).filter(InvoiceDB.timestamp >= shift.start_time).group_by(InvoiceDB.payment_method).all()
    return_rows = db.query(ReturnDB.payment_method, func.coalesce(func.sum(ReturnDB.total_returned), 0.0)).filter(ReturnDB.timestamp >= shift.start_time).group_by(ReturnDB.payment_method).all()
    total_expenses = db.query(func.coalesce(func.sum(ExpenseDB.amount), 0.0)).filter(ExpenseDB.shift_id == shift.id).scalar() or 0.0
    sales_by_method = {normalize_payment_method(m): float(v or 0.0) for m, v in invoice_rows}
    returns_by_method = {normalize_payment_method(m): float(v or 0.0) for m, v in return_rows}
    cash_sales = sales_by_method.get('Cash', 0.0)
    mada_sales = sales_by_method.get('Mada', 0.0)
    credit_sales = sales_by_method.get('Credit', 0.0)
    cash_returns = returns_by_method.get('Cash', 0.0)
    mada_returns = returns_by_method.get('Mada', 0.0)
    credit_returns = returns_by_method.get('Credit', 0.0)

    expected_cash = (cash_sales - cash_returns) - total_expenses
    shift.end_time = get_utc_now(); shift.status = "Closed"; db.commit()
    
    settings = db.query(SettingsDB).first()
    return { "start_time": shift.start_time.isoformat(), "end_time": shift.end_time.isoformat(), "cashier_name": shift.cashier_name, "company": settings.company_name if settings else "المحل", "cash_sales": cash_sales, "mada_sales": mada_sales, "credit_sales": credit_sales, "cash_returns": cash_returns, "mada_returns": mada_returns, "credit_returns": credit_returns, "expenses": total_expenses, "expected_cash": expected_cash, "actual_cash": req.actual_cash, "difference": req.actual_cash - expected_cash }

@app.get("/api/pos/returns/search")
async def search_return(q: str, db: Session = Depends(get_db)):
    inv = invoice_by_visible_number(db, q)
    data = serialize_invoice_for_return(inv, db)
    db.commit()
    return data

@app.post("/api/pos/returns/execute")
async def exec_return(req: ReturnRequest, db: Session = Depends(get_db)):
    if not req.items:
        raise HTTPException(400, "لا يوجد أصناف للإرجاع")

    if req.invoice_number is not None:
        orig_inv = invoice_by_visible_number(db, str(req.invoice_number))
    elif req.original_invoice_uuid:
        # توافق فقط مع الواجهة القديمة، لكن شاشة البحث الجديدة لا تقبل UUID.
        orig_inv = (db.query(InvoiceDB)
                    .options(selectinload(InvoiceDB.items).selectinload(InvoiceItemDB.product), joinedload(InvoiceDB.customer))
                    .filter(InvoiceDB.uuid == req.original_invoice_uuid)
                    .first())
        if not orig_inv:
            raise HTTPException(404, "الفاتورة غير موجودة")
        ensure_invoice_number(orig_inv)
    else:
        raise HTTPException(400, "رقم الفاتورة مطلوب")

    settings = db.query(SettingsDB).first()
    fin_settings = db.query(FinancialSettingDB).first()
    vat_rate = 0.0
    subtotal_before_discount = sum((i.quantity or 0.0) * (i.price_at_sale or 0.0) for i in orig_inv.items)
    discount_ratio = (orig_inv.discount_amount or 0.0) / subtotal_before_discount if subtotal_before_discount > 0 else 0.0
    returned_map = get_invoice_returned_map(db, orig_inv.id)
    invoice_items_by_id = {i.id: i for i in orig_inv.items}
    invoice_items_by_product: Dict[int, List[InvoiceItemDB]] = {}
    for inv_item in orig_inv.items:
        invoice_items_by_product.setdefault(inv_item.product_id, []).append(inv_item)

    total_net_returned, vat_returned, total_returned, total_cogs = 0.0, 0.0, 0.0, 0.0
    total_returned_qty = 0.0
    unique_product_ids = set()
    return_lines: List[ReturnItemDB] = []

    try:
        normalized_lines = [line for line in req.items if line.quantity and line.quantity > 0]
        if not normalized_lines:
            raise ValueError("لا يوجد كميات للإرجاع")

        for r_item in normalized_lines:
            candidate_items: List[InvoiceItemDB]
            if r_item.invoice_item_id:
                inv_item = invoice_items_by_id.get(r_item.invoice_item_id)
                if not inv_item:
                    raise ValueError("بند الفاتورة غير صحيح")
                candidate_items = [inv_item]
            else:
                candidate_items = invoice_items_by_product.get(r_item.product_id, [])
                if not candidate_items:
                    raise ValueError("الصنف غير موجود في الفاتورة")

            qty_to_allocate = float(r_item.quantity)
            for inv_item in candidate_items:
                if qty_to_allocate <= 0:
                    break
                already_returned = returned_map.get(inv_item.id, 0.0)
                remaining = max((inv_item.quantity or 0.0) - already_returned, 0.0)
                if remaining <= 0:
                    continue
                qty = min(qty_to_allocate, remaining)
                qty_to_allocate -= qty
                returned_map[inv_item.id] = already_returned + qty

                prod = db.query(ProductDB).with_for_update().filter(ProductDB.id == inv_item.product_id).first()
                if prod:
                    prod.stock_quantity = (prod.stock_quantity or 0.0) + qty

                gross_line_subtotal = qty * (inv_item.price_at_sale or 0.0)
                net_line_subtotal = gross_line_subtotal * (1 - discount_ratio)
                line_vat = 0.0
                line_total = net_line_subtotal
                line_cogs = (inv_item.cost_at_sale or 0.0) * qty

                total_net_returned += net_line_subtotal
                vat_returned += line_vat
                total_returned += line_total
                total_cogs += line_cogs
                total_returned_qty += qty
                unique_product_ids.add(inv_item.product_id)
                return_lines.append(ReturnItemDB(
                    invoice_item_id=inv_item.id,
                    product_id=inv_item.product_id,
                    quantity=qty,
                    price_at_sale=inv_item.price_at_sale or 0.0,
                    cost_at_sale=inv_item.cost_at_sale or 0.0,
                    line_subtotal=net_line_subtotal,
                    vat_amount=line_vat,
                    line_total=line_total
                ))

            if qty_to_allocate > 0.0001:
                raise ValueError("كمية الإرجاع أكبر من الكمية المتبقية لهذا الصنف")

        if total_returned <= 0:
            raise ValueError("لا يوجد كميات للإرجاع")

        ts = get_utc_now()
        ret_uuid = str(uuid.uuid4())
        ret = ReturnDB(
            original_invoice_uuid=orig_inv.uuid,
            original_invoice_id=orig_inv.id,
            return_uuid=ret_uuid,
            total_returned=total_returned,
            vat_returned=vat_returned,
            returned_items_count=total_returned_qty,
            total_return_qty=total_returned_qty,
            unique_products_count=len(unique_product_ids),
            customer_id=orig_inv.customer_id,
            cashier_name=orig_inv.cashier_name,
            payment_method=normalize_payment_method(orig_inv.payment_method),
            timestamp=ts
        )
        db.add(ret)
        db.flush()
        assign_return_number(db, ret)
        for line in return_lines:
            line.return_id = ret.id
            db.add(line)

        if normalize_payment_method(orig_inv.payment_method) == "Credit":
            reduction = min(float(orig_inv.due_amount or 0.0), total_returned)
            orig_inv.due_amount = max(float(orig_inv.due_amount or 0.0) - reduction, 0.0)
            refresh_invoice_payment_status(orig_inv)

        if normalize_payment_method(orig_inv.payment_method) == "Credit" and orig_inv.customer_id:
            customer = db.query(CustomerDB).with_for_update().filter(CustomerDB.id == orig_inv.customer_id).first()
            if customer:
                customer.balance = max((customer.balance or 0.0) - total_returned, 0.0)
                db.add(CustomerLedgerDB(
                    customer_id=customer.id,
                    return_id=ret.id,
                    movement_type="Return",
                    debit=0.0,
                    credit=total_returned,
                    balance_after=customer.balance,
                    payment_method=orig_inv.payment_method,
                    notes=f"مرتجع فاتورة {ensure_invoice_number(orig_inv)}",
                    timestamp=ts
                ))

        if fin_settings:
            journal = JournalEntryDB(reference=f"RET-{ret.return_number}", description=f"إرجاع مبيعات فاتورة {ensure_invoice_number(orig_inv)}", source_document=ret.return_uuid)
            db.add(journal)
            db.flush()
            pay_acc = payment_account_id(fin_settings, orig_inv.payment_method)
            j_items = [
                JournalItemDB(entry_id=journal.id, account_id=pay_acc, debit=0.0, credit=total_returned, description="رد نقدية/بنك أو تخفيض ذمم"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.sales_account_id, debit=total_net_returned, credit=0.0, description="تخفيض إيراد مبيعات"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.inventory_account_id, debit=total_cogs, credit=0.0, description="إرجاع للمخزون"),
                JournalItemDB(entry_id=journal.id, account_id=fin_settings.cogs_account_id, debit=0.0, credit=total_cogs, description="تخفيض تكلفة المبيعات")
            ]
            db.add_all([ji for ji in j_items if ji.account_id is not None])
            ret.journal_entry_id = journal.id

        db.commit()
        asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
        return {
            "return_uuid": ret.return_uuid,
            "return_number": ret.return_number,
            "invoice_number": ensure_invoice_number(orig_inv),
            "total_returned": total_returned,
            "vat_returned": vat_returned,
            "returned_items_count": total_returned_qty,
            "unique_products_count": len(unique_product_ids),
            "payment_method": ret.payment_method,
            "payment_method_label": payment_method_label(ret.payment_method),
            "timestamp": ret.timestamp.isoformat()
        }
    except Exception as e:
        db.rollback()
        raise HTTPException(400, str(e))

def serialize_return_doc(ret: ReturnDB) -> Dict[str, Any]:
    inv = ret.original_invoice
    return {
        "id": ret.id,
        "return_number": ensure_return_number(ret),
        "return_uuid": ret.return_uuid,
        "invoice_number": ensure_invoice_number(inv) if inv else None,
        "invoice_uuid": ret.original_invoice_uuid,
        "timestamp": ret.timestamp.isoformat(),
        "items_count": ret.unique_products_count or len({i.product_id for i in ret.items}),
        "total_quantity": ret.total_return_qty or ret.returned_items_count or sum(i.quantity for i in ret.items),
        "total_returned": ret.total_returned or 0.0,
        "vat_returned": ret.vat_returned or 0.0,
        "customer": ret.customer.name if ret.customer else (inv.customer.name if inv and inv.customer else "عميل نقدي"),
        "cashier": ret.cashier_name or (inv.cashier_name if inv else "-"),
        "payment_method": ret.payment_method or (inv.payment_method if inv else "-"),
        "payment_method_label": payment_method_label(ret.payment_method or (inv.payment_method if inv else "-")),
        "items": [{
            "product_id": i.product_id,
            "product_name": i.product.name if i.product else "صنف محذوف",
            "quantity": i.quantity or 0.0,
            "price_at_sale": i.price_at_sale or 0.0,
            "line_subtotal": i.line_subtotal or 0.0,
            "vat_amount": i.vat_amount or 0.0,
            "line_total": i.line_total or 0.0
        } for i in ret.items]
    }

@app.get("/api/pos/returns/history")
async def returns_history(q: str = "", payment_method: str = "", start_date: str = "", end_date: str = "", page: int = 1, page_size: int = 25, db: Session = Depends(get_db)):
    page = max(page, 1)
    page_size = min(max(page_size, 1), 100)
    query = db.query(ReturnDB).options(selectinload(ReturnDB.items).selectinload(ReturnItemDB.product), joinedload(ReturnDB.original_invoice).joinedload(InvoiceDB.customer), joinedload(ReturnDB.customer))
    query = date_filter(query, ReturnDB, start_date, end_date)
    if payment_method:
        query = query.filter(ReturnDB.payment_method == normalize_payment_method(payment_method))
    if q:
        q_clean = q.strip()
        if q_clean.isdigit():
            num = int(q_clean)
            query = query.outerjoin(InvoiceDB, ReturnDB.original_invoice_id == InvoiceDB.id).filter((ReturnDB.return_number == num) | (InvoiceDB.invoice_number == num))
        else:
            query = query.filter(ReturnDB.cashier_name.like(f"%{q_clean}%"))
    total_count = query.count()
    docs = query.order_by(desc(ReturnDB.timestamp)).offset((page - 1) * page_size).limit(page_size).all()
    return {"total_count": total_count, "page": page, "page_size": page_size, "items": [serialize_return_doc(r) for r in docs]}

@app.get("/api/pos/returns/{return_number}")
async def get_return_doc(return_number: int, db: Session = Depends(get_db)):
    ret = (db.query(ReturnDB)
           .options(selectinload(ReturnDB.items).selectinload(ReturnItemDB.product), joinedload(ReturnDB.original_invoice).joinedload(InvoiceDB.customer), joinedload(ReturnDB.customer))
           .filter(ReturnDB.return_number == return_number)
           .first())
    if not ret and return_number > 1000:
        ret = (db.query(ReturnDB)
               .options(selectinload(ReturnDB.items).selectinload(ReturnItemDB.product), joinedload(ReturnDB.original_invoice).joinedload(InvoiceDB.customer), joinedload(ReturnDB.customer))
               .filter(ReturnDB.id == return_number - 1000)
               .first())
    if not ret:
        raise HTTPException(404, "سند المرتجع غير موجود")
    ensure_return_number(ret)
    db.commit()
    return serialize_return_doc(ret)

@app.get("/api/pos/customers")
async def get_customers(q: str = "", include_inactive: bool = False, page: int = 1, page_size: int = 100, db: Session = Depends(get_db)):
    page = max(page, 1); page_size = min(max(page_size, 1), 500)
    query = db.query(CustomerDB)
    if not include_inactive:
        query = query.filter(CustomerDB.is_active == True)
    if q:
        query = query.filter((CustomerDB.name.like(f"%{q}%")) | (CustomerDB.phone.like(f"%{q}%")))
    total = query.count()
    customers = query.order_by(CustomerDB.name).offset((page - 1) * page_size).limit(page_size).all()
    return [{"id": c.id, "name": c.name, "phone": c.phone, "points": c.points or 0, "balance": c.balance or 0.0, "credit_limit": c.credit_limit or 0.0, "is_active": c.is_active, "last_purchase_at": c.last_purchase_at.isoformat() if c.last_purchase_at else None} for c in customers]

@app.post("/api/pos/customers")
async def create_cust(req: CustomerCreate, db: Session = Depends(get_db)):
    customer = CustomerDB(name=req.name, phone=req.phone, credit_limit=req.credit_limit or 0.0, is_active=req.is_active)
    db.add(customer); db.commit(); return {"message": "Success", "id": customer.id}

@app.put("/api/pos/customers/{customer_id}")
async def update_customer(customer_id: int, req: CustomerUpdate, db: Session = Depends(get_db)):
    customer = db.query(CustomerDB).filter(CustomerDB.id == customer_id).first()
    if not customer:
        raise HTTPException(404, "العميل غير موجود")
    customer.name = req.name
    customer.phone = req.phone
    customer.credit_limit = max(float(req.credit_limit or 0.0), 0.0)
    customer.is_active = bool(req.is_active)
    db.commit()
    return {"message": "تم تحديث بيانات العميل"}

@app.delete("/api/pos/customers/{customer_id}")
async def delete_customer(customer_id: int, db: Session = Depends(get_db)):
    customer = db.query(CustomerDB).filter(CustomerDB.id == customer_id).first()
    if not customer:
        raise HTTPException(404, "العميل غير موجود")
    has_invoices = db.query(InvoiceDB.id).filter(InvoiceDB.customer_id == customer_id).first() is not None
    has_ledger = db.query(CustomerLedgerDB.id).filter(CustomerLedgerDB.customer_id == customer_id).first() is not None
    if has_invoices or has_ledger or float(customer.balance or 0.0) != 0.0:
        customer.is_active = False
        db.commit()
        return {"message": "تم إيقاف العميل للحفاظ على الفواتير والحسابات القديمة", "soft_deleted": True}
    db.delete(customer)
    db.commit()
    return {"message": "تم حذف العميل", "soft_deleted": False}

@app.post("/api/pos/customers/{customer_id}/opening-balance")
async def customer_opening_balance(customer_id: int, req: CustomerOpeningBalanceReq, db: Session = Depends(get_db)):
    customer = db.query(CustomerDB).with_for_update().filter(CustomerDB.id == customer_id).first()
    if not customer:
        raise HTTPException(404, "العميل غير موجود")
    amount = float(req.amount or 0.0)
    if amount < 0:
        raise HTTPException(400, "الرصيد الافتتاحي لا يقبل قيمة سالبة")
    customer.balance = amount
    db.add(CustomerLedgerDB(customer_id=customer.id, movement_type="OpeningBalance", debit=amount, credit=0.0, balance_after=amount, payment_method="Credit", notes=req.notes or "رصيد افتتاحي"))
    db.commit()
    return {"message": "تم تسجيل الرصيد الافتتاحي", "balance": customer.balance}

@app.get("/api/pos/customers/aging")
async def customers_aging(db: Session = Depends(get_db)):
    aging = empty_aging(); details = []
    today = get_utc_now()
    rows = (db.query(InvoiceDB).options(joinedload(InvoiceDB.customer))
            .filter(InvoiceDB.payment_method == "Credit", InvoiceDB.due_amount > 0)
            .order_by(InvoiceDB.timestamp.asc()).all())
    for inv in rows:
        age = max((today - inv.timestamp).days, 0)
        bucket = aging_bucket(age)
        due = float(inv.due_amount or 0.0)
        aging[bucket] += due
        details.append({"invoice_number": inv.invoice_number or inv.id + 1000, "customer_id": inv.customer_id, "customer_name": inv.customer.name if inv.customer else "---", "date": inv.timestamp.isoformat(), "age_days": age, "due_amount": due, "bucket": bucket})
    return {"aging": aging, "total_due": sum(aging.values()), "items": details}

@app.get("/api/pos/customers/{customer_id}/ledger")
async def customer_ledger(customer_id: int, page: int = 1, page_size: int = 50, db: Session = Depends(get_db)):
    customer = db.query(CustomerDB).filter(CustomerDB.id == customer_id).first()
    if not customer: raise HTTPException(404, "العميل غير موجود")
    rows = (db.query(CustomerLedgerDB)
            .filter(CustomerLedgerDB.customer_id == customer_id)
            .order_by(desc(CustomerLedgerDB.timestamp))
            .offset((max(page, 1) - 1) * min(max(page_size, 1), 100))
            .limit(min(max(page_size, 1), 100)).all())
    return {"customer": {"id": customer.id, "name": customer.name, "balance": customer.balance}, "items": [{"timestamp": r.timestamp.isoformat(), "movement_type": r.movement_type, "debit": r.debit, "credit": r.credit, "balance_after": r.balance_after, "payment_method": r.payment_method, "notes": r.notes} for r in rows]}

@app.post("/api/pos/customers/{customer_id}/payments")
async def record_customer_payment(customer_id: int, req: CustomerPaymentCreate, db: Session = Depends(get_db)):
    if req.amount <= 0:
        raise HTTPException(400, "المبلغ غير صحيح")
    customer = db.query(CustomerDB).with_for_update().filter(CustomerDB.id == customer_id).first()
    if not customer:
        raise HTTPException(404, "العميل غير موجود")

    requested_amount = float(req.amount)
    payable_balance = max(float(customer.balance or 0.0), 0.0)
    amount = min(requested_amount, payable_balance) if payable_balance > 0 else requested_amount

    remaining_to_allocate = amount
    credit_invoices = (db.query(InvoiceDB)
                       .filter(InvoiceDB.customer_id == customer.id, InvoiceDB.payment_method == "Credit", InvoiceDB.due_amount > 0)
                       .order_by(InvoiceDB.timestamp.asc(), InvoiceDB.id.asc())
                       .all())
    for inv in credit_invoices:
        if remaining_to_allocate <= 0:
            break
        due = float(inv.due_amount or 0.0)
        applied = min(due, remaining_to_allocate)
        inv.due_amount = max(due - applied, 0.0)
        inv.paid_amount = float(inv.paid_amount or 0.0) + applied
        refresh_invoice_payment_status(inv)
        remaining_to_allocate -= applied

    customer.balance = max(payable_balance - amount, 0.0)
    db.add(CustomerLedgerDB(customer_id=customer.id, movement_type="Payment", debit=0.0, credit=amount, balance_after=customer.balance, payment_method=normalize_payment_method(req.payment_method), notes=req.notes or "سداد من العميل"))
    db.commit()
    return {"message": "تم تسجيل السداد", "paid": amount, "remaining_balance": customer.balance}

@app.get("/api/pos/customers/{customer_id}/statement")
async def customer_statement(customer_id: int, start_date: str = "", end_date: str = "", db: Session = Depends(get_db)):
    customer = db.query(CustomerDB).filter(CustomerDB.id == customer_id).first()
    if not customer:
        raise HTTPException(404, "العميل غير موجود")
    query = db.query(CustomerLedgerDB).filter(CustomerLedgerDB.customer_id == customer_id)
    if start_date:
        try:
            query = query.filter(CustomerLedgerDB.timestamp >= datetime.datetime.strptime(start_date, "%Y-%m-%d"))
        except ValueError:
            raise HTTPException(400, "تاريخ البداية غير صحيح")
    if end_date:
        try:
            query = query.filter(CustomerLedgerDB.timestamp < datetime.datetime.strptime(end_date, "%Y-%m-%d") + datetime.timedelta(days=1))
        except ValueError:
            raise HTTPException(400, "تاريخ النهاية غير صحيح")
    rows = query.order_by(CustomerLedgerDB.timestamp.asc(), CustomerLedgerDB.id.asc()).all()
    debit_total = sum(float(r.debit or 0.0) for r in rows)
    credit_total = sum(float(r.credit or 0.0) for r in rows)
    return {
        "customer": {
            "id": customer.id,
            "name": customer.name,
            "phone": customer.phone,
            "points": customer.points or 0,
            "balance": float(customer.balance or 0.0),
            "credit_limit": float(customer.credit_limit or 0.0),
            "is_active": bool(customer.is_active),
            "last_purchase_at": customer.last_purchase_at.isoformat() if customer.last_purchase_at else None,
        },
        "summary": {"debit": debit_total, "credit": credit_total, "balance": float(customer.balance or 0.0), "count": len(rows)},
        "items": [{
            "timestamp": r.timestamp.isoformat(),
            "movement_type": r.movement_type,
            "movement_label": {
                "OpeningBalance": "رصيد افتتاحي", "CreditSale": "بيع آجل", "Payment": "سداد", "Return": "مرتجع"
            }.get(r.movement_type, r.movement_type),
            "debit": float(r.debit or 0.0),
            "credit": float(r.credit or 0.0),
            "balance_after": float(r.balance_after or 0.0),
            "payment_method": r.payment_method,
            "notes": r.notes,
        } for r in rows]
    }


def serialize_invoice_doc(inv: InvoiceDB, settings: Optional[SettingsDB] = None):
    subtotal = sum(float(i.quantity or 0.0) * float(i.price_at_sale or 0.0) for i in inv.items)
    return {
        "id": inv.id,
        "uuid": inv.uuid,
        "invoice_number": inv.invoice_number or (inv.id + 1000),
        "timestamp": inv.timestamp.isoformat(),
        "customer_id": inv.customer_id,
        "customer_name": inv.customer.name if inv.customer else "عميل نقدي",
        "cashier_name": inv.cashier_name or "-",
        "payment_method": inv.payment_method,
        "payment_method_label": payment_method_label(inv.payment_method),
        "payment_status": inv.payment_status or "Paid",
        "paid_amount": float(inv.paid_amount or 0.0),
        "due_amount": float(inv.due_amount or 0.0),
        "subtotal": subtotal,
        "discount": float(inv.discount_amount or 0.0),
        "total_amount": float(inv.total_amount or 0.0),
        "company": settings.company_name if settings else "النظام",
        "header": settings.receipt_header if settings else "",
        "footer": settings.receipt_footer if settings else "",
        "items": [{
            "product_id": item.product_id,
            "name": item.product.name if item.product else "صنف محذوف",
            "quantity": float(item.quantity or 0.0),
            "price": float(item.price_at_sale or 0.0),
            "line_total": float(item.quantity or 0.0) * float(item.price_at_sale or 0.0),
        } for item in inv.items]
    }

@app.get("/api/pos/invoices/reprint/{invoice_number}")
async def reprint_invoice(invoice_number: int, db: Session = Depends(get_db)):
    inv = (db.query(InvoiceDB)
           .options(joinedload(InvoiceDB.customer), selectinload(InvoiceDB.items).joinedload(InvoiceItemDB.product))
           .filter(InvoiceDB.invoice_number == invoice_number)
           .first())
    if not inv:
        raise HTTPException(404, "الفاتورة غير موجودة")
    settings = db.query(SettingsDB).first()
    return serialize_invoice_doc(inv, settings)

@app.get("/api/pos/invoices/history")
async def invoices_history(q: str = "", customer_id: Optional[int] = None, start_date: str = "", end_date: str = "", page: int = 1, page_size: int = 50, db: Session = Depends(get_db)):
    page = max(page, 1); page_size = min(max(page_size, 1), 100)
    query = db.query(InvoiceDB).options(joinedload(InvoiceDB.customer)).order_by(desc(InvoiceDB.timestamp))
    if q:
        if q.strip().isdigit():
            query = query.filter(InvoiceDB.invoice_number == int(q.strip()))
        else:
            query = query.join(CustomerDB, InvoiceDB.customer_id == CustomerDB.id, isouter=True).filter(CustomerDB.name.like(f"%{q}%"))
    if customer_id:
        query = query.filter(InvoiceDB.customer_id == customer_id)
    if start_date:
        try:
            query = query.filter(InvoiceDB.timestamp >= datetime.datetime.strptime(start_date, "%Y-%m-%d"))
        except ValueError:
            raise HTTPException(400, "تاريخ البداية غير صحيح")
    if end_date:
        try:
            query = query.filter(InvoiceDB.timestamp < datetime.datetime.strptime(end_date, "%Y-%m-%d") + datetime.timedelta(days=1))
        except ValueError:
            raise HTTPException(400, "تاريخ النهاية غير صحيح")
    total = query.count()
    rows = query.offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": [{
        "id": inv.id,
        "invoice_number": inv.invoice_number or (inv.id + 1000),
        "timestamp": inv.timestamp.isoformat(),
        "customer_name": inv.customer.name if inv.customer else "عميل نقدي",
        "cashier_name": inv.cashier_name or "-",
        "payment_method_label": payment_method_label(inv.payment_method),
        "payment_status": inv.payment_status or "Paid",
        "total_amount": float(inv.total_amount or 0.0),
        "paid_amount": float(inv.paid_amount or 0.0),
        "due_amount": float(inv.due_amount or 0.0),
    } for inv in rows]}

@app.get("/api/pos/suppliers")
async def get_suppliers(q: str = "", include_inactive: bool = False, page: int = 1, page_size: int = 100, db: Session = Depends(get_db)):
    page = max(page, 1); page_size = min(max(page_size, 1), 500)
    query = db.query(SupplierDB)
    if not include_inactive:
        query = query.filter(SupplierDB.is_active == True)
    if q:
        query = query.filter((SupplierDB.name.like(f"%{q}%")) | (SupplierDB.company.like(f"%{q}%")) | (SupplierDB.phone.like(f"%{q}%")))
    suppliers = query.order_by(SupplierDB.name).offset((page - 1) * page_size).limit(page_size).all()
    return [{"id": s.id, "name": s.name, "phone": s.phone, "company": s.company, "balance": s.balance or 0.0, "credit_limit": s.credit_limit or 0.0, "is_active": s.is_active, "last_purchase_at": s.last_purchase_at.isoformat() if s.last_purchase_at else None} for s in suppliers]

@app.post("/api/pos/suppliers")
async def create_supp(req: SupplierCreate, db: Session = Depends(get_db)):
    supplier = SupplierDB(name=req.name, phone=req.phone, company=req.company, balance=0.0, credit_limit=req.credit_limit or 0.0, is_active=req.is_active)
    db.add(supplier); db.commit()
    return {"message": "Success", "id": supplier.id}

@app.put("/api/pos/suppliers/{supplier_id}")
async def update_supplier(supplier_id: int, req: SupplierUpdate, db: Session = Depends(get_db)):
    supplier = db.query(SupplierDB).filter(SupplierDB.id == supplier_id).first()
    if not supplier:
        raise HTTPException(404, "المورد غير موجود")
    supplier.name = req.name
    supplier.phone = req.phone
    supplier.company = req.company
    supplier.credit_limit = max(float(req.credit_limit or 0.0), 0.0)
    supplier.is_active = bool(req.is_active)
    db.commit()
    return {"message": "تم تحديث بيانات المورد"}

@app.delete("/api/pos/suppliers/{supplier_id}")
async def delete_supplier(supplier_id: int, db: Session = Depends(get_db)):
    supplier = db.query(SupplierDB).filter(SupplierDB.id == supplier_id).first()
    if not supplier:
        raise HTTPException(404, "المورد غير موجود")
    has_purchases = db.query(PurchaseDB.id).filter(PurchaseDB.supplier_id == supplier_id).first() is not None
    has_ledger = db.query(SupplierLedgerDB.id).filter(SupplierLedgerDB.supplier_id == supplier_id).first() is not None
    if has_purchases or has_ledger or float(supplier.balance or 0.0) != 0.0:
        supplier.is_active = False
        db.commit()
        return {"message": "تم إيقاف المورد للحفاظ على المشتريات والحسابات القديمة", "soft_deleted": True}
    db.delete(supplier)
    db.commit()
    return {"message": "تم حذف المورد", "soft_deleted": False}

@app.post("/api/pos/suppliers/{supplier_id}/opening-balance")
async def supplier_opening_balance(supplier_id: int, req: SupplierOpeningBalanceReq, db: Session = Depends(get_db)):
    supplier = db.query(SupplierDB).with_for_update().filter(SupplierDB.id == supplier_id).first()
    if not supplier:
        raise HTTPException(404, "المورد غير موجود")
    amount = float(req.amount or 0.0)
    if amount < 0:
        raise HTTPException(400, "الرصيد الافتتاحي لا يقبل قيمة سالبة")
    supplier.balance = amount
    db.add(SupplierLedgerDB(supplier_id=supplier.id, movement_type="OpeningBalance", debit=amount, credit=0.0, balance_after=amount, payment_method="Credit", notes=req.notes or "رصيد افتتاحي"))
    db.commit()
    return {"message": "تم تسجيل الرصيد الافتتاحي", "balance": supplier.balance}

@app.get("/api/pos/suppliers/aging")
async def suppliers_aging(db: Session = Depends(get_db)):
    aging = empty_aging(); details = []
    today = get_utc_now()
    rows = (db.query(PurchaseDB).options(joinedload(PurchaseDB.supplier))
            .filter(PurchaseDB.due_amount > 0)
            .order_by(PurchaseDB.timestamp.asc()).all())
    for po in rows:
        age = max((today - po.timestamp).days, 0)
        bucket = aging_bucket(age)
        due = float(po.due_amount or 0.0)
        aging[bucket] += due
        details.append({"purchase_number": po.purchase_number or po.id + 5000, "supplier_id": po.supplier_id, "supplier_name": po.supplier.name if po.supplier else "---", "date": po.timestamp.isoformat(), "age_days": age, "due_amount": due, "bucket": bucket})
    return {"aging": aging, "total_due": sum(aging.values()), "items": details}

@app.get("/api/pos/suppliers/{supplier_id}/ledger")
async def supplier_ledger(supplier_id: int, page: int = 1, page_size: int = 50, db: Session = Depends(get_db)):
    supplier = db.query(SupplierDB).filter(SupplierDB.id == supplier_id).first()
    if not supplier:
        raise HTTPException(404, "المورد غير موجود")
    page = max(page, 1); page_size = min(max(page_size, 1), 100)
    rows = (db.query(SupplierLedgerDB)
            .filter(SupplierLedgerDB.supplier_id == supplier_id)
            .order_by(desc(SupplierLedgerDB.timestamp))
            .offset((page - 1) * page_size)
            .limit(page_size).all())
    return {
        "supplier": {"id": supplier.id, "name": supplier.name, "balance": supplier.balance or 0.0},
        "items": [{
            "timestamp": r.timestamp.isoformat(),
            "movement_type": r.movement_type,
            "debit": r.debit or 0.0,
            "credit": r.credit or 0.0,
            "balance_after": r.balance_after or 0.0,
            "payment_method": r.payment_method,
            "payment_method_label": payment_method_label(r.payment_method),
            "notes": r.notes
        } for r in rows]
    }

@app.post("/api/pos/suppliers/{supplier_id}/payments")
async def record_supplier_payment(supplier_id: int, req: SupplierPaymentCreate, db: Session = Depends(get_db)):
    if req.amount <= 0:
        raise HTTPException(400, "المبلغ غير صحيح")
    supplier = db.query(SupplierDB).with_for_update().filter(SupplierDB.id == supplier_id).first()
    if not supplier:
        raise HTTPException(404, "المورد غير موجود")

    requested_amount = float(req.amount)
    payable_balance = max(float(supplier.balance or 0.0), 0.0)
    amount = min(requested_amount, payable_balance) if payable_balance > 0 else requested_amount
    remaining_to_allocate = amount

    credit_purchases = (db.query(PurchaseDB)
                        .filter(PurchaseDB.supplier_id == supplier.id, PurchaseDB.due_amount > 0)
                        .order_by(PurchaseDB.timestamp.asc(), PurchaseDB.id.asc())
                        .all())
    for po in credit_purchases:
        if remaining_to_allocate <= 0:
            break
        due = float(po.due_amount or 0.0)
        applied = min(due, remaining_to_allocate)
        po.due_amount = max(due - applied, 0.0)
        po.paid_amount = float(po.paid_amount or 0.0) + applied
        refresh_purchase_payment_status(po)
        remaining_to_allocate -= applied

    add_supplier_ledger_entry(
        db, supplier, movement_type="Payment", debit=0.0, credit=amount,
        payment_method=req.payment_method, notes=req.notes or "سداد للمورد"
    )
    db.commit()
    return {"message": "تم تسجيل سداد المورد", "paid": amount, "remaining_balance": supplier.balance or 0.0}

@app.get("/api/pos/purchases")
async def get_purchases(db: Session = Depends(get_db)):
    purchases = (db.query(PurchaseDB)
                 .options(joinedload(PurchaseDB.supplier), selectinload(PurchaseDB.items))
                 .order_by(PurchaseDB.id.desc()).limit(50).all())
    return [{
        "id": p.id,
        "uuid": p.uuid,
        "purchase_number": p.purchase_number or (p.id + 5000),
        "supplier_id": p.supplier_id,
        "supplier_name": p.supplier.name if p.supplier else "---",
        "total_amount": p.total_amount or 0.0,
        "payment_method": normalize_payment_method(p.payment_method),
        "payment_method_label": payment_method_label(p.payment_method),
        "payment_status": p.payment_status or "Paid",
        "paid_amount": p.paid_amount or 0.0,
        "due_amount": p.due_amount or 0.0,
        "timestamp": p.timestamp.isoformat(),
        "items_count": len(p.items)
    } for p in purchases]

@app.post("/api/pos/purchases")
async def create_purchase(req: PurchaseCreate, db: Session = Depends(get_db)):
    if not req.items:
        raise HTTPException(400, "لا توجد أصناف")

    payment_method = normalize_payment_method(req.payment_method)
    if payment_method == "Credit" and not req.supplier_id:
        raise HTTPException(400, "الشراء الآجل يتطلب اختيار مورد")

    total = 0.0
    ts = get_utc_now()
    po_uuid = ts.strftime("5%y%m%d%H%M%S") + str(random.randint(10, 99))
    supplier = None
    if req.supplier_id:
        supplier = db.query(SupplierDB).with_for_update().filter(SupplierDB.id == req.supplier_id, SupplierDB.is_active == True).first()
        if not supplier:
            raise HTTPException(404, "المورد غير موجود أو موقوف")

    try:
        po = PurchaseDB(uuid=po_uuid, supplier_id=req.supplier_id, timestamp=ts, payment_method=payment_method)
        db.add(po); db.flush(); assign_purchase_number(db, po); db.flush()
        for item in req.items:
            if item.quantity <= 0:
                continue
            db.add(PurchaseItemDB(purchase_id=po.id, product_id=item.product_id, quantity=item.quantity, cost_price=item.cost_price))
            total += (item.quantity * item.cost_price)
            prod = db.query(ProductDB).with_for_update().filter(ProductDB.id == item.product_id).first()
            if prod:
                old_qty = max(0, prod.stock_quantity or 0.0)
                old_val = old_qty * (prod.cost_price or 0.0)
                new_val = item.quantity * item.cost_price
                total_qty = old_qty + item.quantity
                if total_qty > 0:
                    prod.cost_price = (old_val + new_val) / total_qty
                before_stock_qty = float(prod.stock_quantity or 0.0)
                prod.stock_quantity = before_stock_qty + item.quantity
                record_inventory_movement(
                    db, prod, movement_type="Purchase", qty_in=item.quantity, qty_out=0.0,
                    balance_before=before_stock_qty, balance_after=prod.stock_quantity,
                    source_type="Purchase", source_id=po.id, unit_cost=item.cost_price, unit_price=prod.price,
                    notes=f"شراء رقم {po.purchase_number or po.uuid}"
                )

        if total <= 0:
            raise ValueError("إجمالي الشراء صفر")

        if payment_method == "Credit":
            paid_amount = min(max(float(req.paid_amount or 0.0), 0.0), total)
        else:
            paid_amount = total
        due_amount = max(total - paid_amount, 0.0)
        if supplier and payment_method == "Credit":
            supplier_limit = float(supplier.credit_limit or 0.0)
            if supplier_limit > 0 and (float(supplier.balance or 0.0) + due_amount) > supplier_limit:
                raise ValueError(f"تجاوز حد الائتمان للمورد. الحد: {supplier_limit:.2f}، الرصيد الحالي: {float(supplier.balance or 0.0):.2f}")

        po.total_amount = total
        po.paid_amount = paid_amount
        po.due_amount = due_amount
        refresh_purchase_payment_status(po)

        if supplier:
            supplier.last_purchase_at = ts
        if supplier and due_amount > 0:
            add_supplier_ledger_entry(
                db, supplier, movement_type="CreditPurchase", debit=due_amount, credit=0.0, purchase_id=po.id,
                payment_method="Credit", notes=f"شراء آجل رقم {po.uuid}"
            )
        if supplier and payment_method == "Credit" and paid_amount > 0:
            # توثيق الدفعة المقدمة داخل كشف المورد بدون تغيير الرصيد، لأن الرصيد المسجل هو المتبقي فقط.
            db.add(SupplierLedgerDB(
                supplier_id=supplier.id, purchase_id=po.id, movement_type="AdvancePayment",
                debit=0.0, credit=0.0, balance_after=supplier.balance or 0.0,
                payment_method=payment_method, notes=f"دفعة مقدمة على أمر شراء {po.uuid}: {paid_amount:.2f}"
            ))

        db.commit()
        asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
        return {
            "message": "Success",
            "uuid": po.uuid,
            "total_amount": po.total_amount,
            "payment_method": po.payment_method,
            "payment_status": po.payment_status,
            "paid_amount": po.paid_amount,
            "due_amount": po.due_amount,
            "supplier_balance": supplier.balance if supplier else 0.0
        }
    except Exception as e:
        db.rollback()
        raise HTTPException(500, str(e))


@app.get("/api/pos/purchase-returns/search")
async def search_purchase_for_return(q: str, db: Session = Depends(get_db)):
    raw = (q or "").strip()
    if not raw:
        raise HTTPException(400, "أدخل رقم أمر الشراء")
    if not raw.isdigit():
        raise HTTPException(400, "البحث يكون برقم أمر الشراء فقط")
    purchase_number = int(raw)
    po = (db.query(PurchaseDB)
          .options(joinedload(PurchaseDB.supplier), selectinload(PurchaseDB.items).joinedload(PurchaseItemDB.product))
          .filter(PurchaseDB.purchase_number == purchase_number)
          .first())
    if not po:
        raise HTTPException(404, "أمر الشراء غير موجود")
    returned_rows = (db.query(PurchaseReturnItemDB.purchase_item_id, func.sum(PurchaseReturnItemDB.quantity).label("qty"))
                     .join(PurchaseReturnDB, PurchaseReturnDB.id == PurchaseReturnItemDB.purchase_return_id)
                     .filter(PurchaseReturnDB.original_purchase_id == po.id)
                     .group_by(PurchaseReturnItemDB.purchase_item_id)
                     .all())
    returned_map = {int(pid): float(qty or 0.0) for pid, qty in returned_rows if pid is not None}
    items = []
    for item in po.items:
        purchased_qty = float(item.quantity or 0.0)
        returned_qty = float(returned_map.get(item.id, 0.0))
        remaining_qty = max(purchased_qty - returned_qty, 0.0)
        prod = item.product or db.query(ProductDB).filter(ProductDB.id == item.product_id).first()
        items.append({
            "purchase_item_id": item.id,
            "product_id": item.product_id,
            "product_name": prod.name if prod else "صنف محذوف",
            "purchased_qty": purchased_qty,
            "returned_qty": returned_qty,
            "remaining_qty": remaining_qty,
            "current_stock": float(prod.stock_quantity or 0.0) if prod else 0.0,
            "cost_price": float(item.cost_price or 0.0),
            "line_total": float(item.cost_price or 0.0) * remaining_qty,
        })
    return {"id": po.id, "uuid": po.uuid, "purchase_number": po.purchase_number or (po.id + 5000), "timestamp": po.timestamp.isoformat(), "supplier_id": po.supplier_id, "supplier_name": po.supplier.name if po.supplier else "---", "payment_method": normalize_payment_method(po.payment_method), "payment_method_label": payment_method_label(po.payment_method), "payment_status": po.payment_status or "Paid", "total_amount": float(po.total_amount or 0.0), "paid_amount": float(po.paid_amount or 0.0), "due_amount": float(po.due_amount or 0.0), "items": items}

@app.get("/api/pos/purchase-returns")
async def get_purchase_returns(q: str = "", supplier_id: Optional[int] = None, page: int = 1, page_size: int = 50, db: Session = Depends(get_db)):
    page = max(int(page or 1), 1)
    page_size = min(max(int(page_size or 50), 1), 200)
    query = db.query(PurchaseReturnDB).options(joinedload(PurchaseReturnDB.supplier), joinedload(PurchaseReturnDB.purchase), selectinload(PurchaseReturnDB.items))
    if q:
        q_str = q.strip()
        q_text = f"%{q_str}%"
        if q_str.isdigit():
            po_ids = db.query(PurchaseDB.id).filter(PurchaseDB.purchase_number == int(q_str))
            query = query.filter((PurchaseReturnDB.purchase_return_number == int(q_str)) | (PurchaseReturnDB.original_purchase_id.in_(po_ids)))
        else:
            query = query.join(SupplierDB, SupplierDB.id == PurchaseReturnDB.supplier_id, isouter=True).filter((SupplierDB.name.like(q_text)) | (SupplierDB.company.like(q_text)))
    if supplier_id:
        query = query.filter(PurchaseReturnDB.supplier_id == supplier_id)
    total_count = query.count()
    rows = query.order_by(desc(PurchaseReturnDB.timestamp)).offset((page - 1) * page_size).limit(page_size).all()
    return {"total_count": total_count, "page": page, "page_size": page_size, "items": [{"id": r.id, "return_uuid": r.return_uuid, "purchase_return_number": r.purchase_return_number or (r.id + 8000), "purchase_number": (r.purchase.purchase_number or r.purchase.id + 5000) if r.purchase else "-", "timestamp": r.timestamp.isoformat(), "supplier_id": r.supplier_id, "supplier_name": r.supplier.name if r.supplier else "---", "payment_method": payment_method_label(r.payment_method), "total_returned": float(r.total_returned or 0.0), "returned_items_count": float(r.returned_items_count or 0.0), "unique_products_count": int(r.unique_products_count or len(r.items or [])), "notes": r.notes} for r in rows]}

@app.post("/api/pos/purchase-returns/execute")
async def execute_purchase_return(req: PurchaseReturnRequest, db: Session = Depends(get_db)):
    if not req.items:
        raise HTTPException(400, "لا توجد أصناف للإرجاع")
    po_query_base = db.query(PurchaseDB).options(joinedload(PurchaseDB.supplier), selectinload(PurchaseDB.items))
    po = None
    if req.purchase_number:
        po = po_query_base.filter(PurchaseDB.purchase_number == int(req.purchase_number)).first()
    elif req.original_purchase_uuid:
        po = po_query_base.filter(PurchaseDB.uuid == req.original_purchase_uuid).first()
    if not po:
        raise HTTPException(404, "أمر الشراء غير موجود")
    returned_rows = (db.query(PurchaseReturnItemDB.purchase_item_id, func.sum(PurchaseReturnItemDB.quantity).label("qty"))
                     .join(PurchaseReturnDB, PurchaseReturnDB.id == PurchaseReturnItemDB.purchase_return_id)
                     .filter(PurchaseReturnDB.original_purchase_id == po.id)
                     .group_by(PurchaseReturnItemDB.purchase_item_id)
                     .all())
    returned_map = {int(pid): float(qty or 0.0) for pid, qty in returned_rows if pid is not None}
    purchase_items_by_id = {i.id: i for i in po.items}
    purchase_items_by_product = {i.product_id: i for i in po.items}
    try:
        ts = get_utc_now()
        ret_uuid = ts.strftime("8%y%m%d%H%M%S") + str(random.randint(10, 99))
        ret = PurchaseReturnDB(return_uuid=ret_uuid, original_purchase_id=po.id, original_purchase_uuid=po.uuid, supplier_id=po.supplier_id, payment_method=po.payment_method, notes=req.notes, timestamp=ts)
        db.add(ret); db.flush(); assign_purchase_return_number(db, ret); db.flush()
        total_returned = 0.0; total_qty = 0.0; unique_products = set()
        for r_item in req.items:
            qty = float(r_item.quantity or 0.0)
            if qty <= 0:
                continue
            src_item = purchase_items_by_id.get(int(r_item.purchase_item_id)) if r_item.purchase_item_id else purchase_items_by_product.get(int(r_item.product_id or 0))
            if not src_item:
                raise ValueError("الصنف غير موجود في أمر الشراء")
            previously_returned = float(returned_map.get(src_item.id, 0.0))
            remaining = max(float(src_item.quantity or 0.0) - previously_returned, 0.0)
            if qty > remaining + 0.0001:
                raise ValueError(f"كمية الإرجاع أكبر من المتبقي للصنف رقم {src_item.product_id}")
            prod = db.query(ProductDB).with_for_update().filter(ProductDB.id == src_item.product_id).first()
            if not prod:
                raise ValueError("الصنف غير موجود في قاعدة البيانات")
            before_stock = float(prod.stock_quantity or 0.0)
            if before_stock + 0.0001 < qty:
                raise ValueError(f"المخزون الحالي لا يكفي لإرجاع {prod.name}. المتاح: {before_stock:.2f}")
            prod.stock_quantity = before_stock - qty
            cost = float(src_item.cost_price or prod.cost_price or 0.0)
            line_total = qty * cost
            db.add(PurchaseReturnItemDB(purchase_return_id=ret.id, purchase_item_id=src_item.id, product_id=prod.id, quantity=qty, cost_price=cost, line_total=line_total))
            record_inventory_movement(db, prod, movement_type="PurchaseReturn", qty_in=0.0, qty_out=qty, balance_before=before_stock, balance_after=prod.stock_quantity, source_type="PurchaseReturn", source_id=ret.id, unit_cost=cost, unit_price=prod.price, notes=f"مرتجع شراء رقم {ret.purchase_return_number} لأمر شراء {po.purchase_number or po.uuid}")
            total_returned += line_total; total_qty += qty; unique_products.add(prod.id)
        if total_returned <= 0:
            raise ValueError("لا توجد كميات صالحة للإرجاع")
        ret.total_returned = total_returned; ret.returned_items_count = total_qty; ret.unique_products_count = len(unique_products)
        supplier = po.supplier
        if supplier:
            add_supplier_ledger_entry(db, supplier, movement_type="PurchaseReturn", debit=0.0, credit=total_returned, purchase_id=po.id, payment_method=po.payment_method, notes=f"مرتجع شراء رقم {ret.purchase_return_number} لأمر شراء {po.purchase_number or po.uuid}")
        remaining_value = total_returned
        due_before = float(po.due_amount or 0.0)
        due_reduce = min(due_before, remaining_value)
        po.due_amount = max(due_before - due_reduce, 0.0)
        remaining_value -= due_reduce
        if remaining_value > 0:
            po.paid_amount = max(float(po.paid_amount or 0.0) - remaining_value, 0.0)
        refresh_purchase_payment_status(po)
        db.commit(); asyncio.create_task(manager.broadcast(json.dumps({"type": "PRODUCT_UPDATE"})))
        return {"message": "تم تنفيذ مرتجع الشراء وتحديث المخزون وحساب المورد", "purchase_return_number": ret.purchase_return_number, "return_uuid": ret.return_uuid, "purchase_number": po.purchase_number or (po.id + 5000), "total_returned": ret.total_returned, "returned_items_count": ret.returned_items_count, "supplier_balance": supplier.balance if supplier else 0.0, "timestamp": ret.timestamp.isoformat()}
    except Exception as e:
        db.rollback()
        raise HTTPException(400, str(e))

@app.get("/api/pos/reports/generate")
async def generate_comprehensive_report(type: str, start_date: str = "", end_date: str = "", page: int = 1, page_size: int = 50, name_filter: str = "", customer_name: str = "", supplier_name: str = "", employee_name: str = "", db: Session = Depends(get_db)):
    settings = get_or_create_settings(db)
    comp_name = settings.company_name if settings else "النظام المحاسبي"
    date_str = get_utc_now().strftime("%Y-%m-%d")
    report_name_filter = (name_filter or customer_name or supplier_name or employee_name or "").strip()

    def inv_query():
        return date_filter(db.query(InvoiceDB), InvoiceDB, start_date, end_date)

    def ret_query():
        return date_filter(db.query(ReturnDB), ReturnDB, start_date, end_date)

    def po_query():
        return date_filter(db.query(PurchaseDB), PurchaseDB, start_date, end_date)

    def poret_query():
        return date_filter(db.query(PurchaseReturnDB), PurchaseReturnDB, start_date, end_date)

    if type == "dashboard":
        invoices = inv_query().all()
        returns = ret_query().all()
        sales_total = sum(i.total_amount or 0.0 for i in invoices)
        returns_total = sum(r.total_returned or 0.0 for r in returns)
        count = len(invoices)
        avg = (sales_total / count) if count > 0 else 0
        top_products_db = (date_filter(db.query(InvoiceItemDB.product_id, ProductDB.name, func.sum(InvoiceItemDB.quantity).label('qty'))
                           .join(InvoiceDB, InvoiceDB.id == InvoiceItemDB.invoice_id)
                           .join(ProductDB, ProductDB.id == InvoiceItemDB.product_id), InvoiceDB, start_date, end_date)
                           .group_by(InvoiceItemDB.product_id, ProductDB.name)
                           .order_by(func.sum(InvoiceItemDB.quantity).desc())
                           .limit(10).all())
        top_products = [{"name": name or "محذوف", "qty": float(qty or 0)} for _, name, qty in top_products_db]
        return {"company": comp_name, "title": "لوحة القيادة (ملخص الأداء المالي)", "date": date_str, "sales_total": sales_total, "returns_total": returns_total, "net_sales": sales_total - returns_total, "count": count, "avg": avg, "top_products": top_products}

    elif type == "invoices_history":
        page = max(page, 1); page_size = min(max(page_size, 1), 200)
        query = inv_query().options(joinedload(InvoiceDB.customer)).order_by(desc(InvoiceDB.timestamp))
        total_count = query.count()
        invoices = query.offset((page - 1) * page_size).limit(page_size).all()
        items = [{"uuid": i.uuid, "invoice_number": ensure_invoice_number(i), "date": i.timestamp.strftime("%Y-%m-%d %H:%M"), "method": payment_method_label(i.payment_method), "payment_method": normalize_payment_method(i.payment_method), "payment_status": i.payment_status or "Paid", "customer": i.customer.name if i.customer else "عميل نقدي", "cashier": i.cashier_name or "-", "total": i.total_amount or 0.0, "paid_amount": i.paid_amount or 0.0, "due_amount": i.due_amount or 0.0} for i in invoices]
        total_sum = sum(float(i[0] or 0.0) for i in inv_query().with_entities(InvoiceDB.total_amount).all())
        return {"company": comp_name, "title": "سجل الفواتير التفصيلي", "date": date_str, "count": total_count, "total": total_sum, "items": items, "page": page, "page_size": page_size}

    elif type == "sales":
        invoices = inv_query().all()
        returns = ret_query().all()
        count = len(invoices)
        gross_total = sum(i.total_amount or 0.0 for i in invoices)
        discount = sum(i.discount_amount or 0.0 for i in invoices)
        vat = 0.0
        sales_before_tax = gross_total
        returns_total = sum(r.total_returned or 0.0 for r in returns)
        cash = sum(i.total_amount or 0.0 for i in invoices if normalize_payment_method(i.payment_method) == "Cash")
        mada = sum(i.total_amount or 0.0 for i in invoices if normalize_payment_method(i.payment_method) == "Mada")
        credit = sum(i.total_amount or 0.0 for i in invoices if normalize_payment_method(i.payment_method) == "Credit")
        avg = gross_total / count if count else 0.0
        max_invoice = max([i.total_amount or 0.0 for i in invoices], default=0.0)
        min_invoice = min([i.total_amount or 0.0 for i in invoices], default=0.0)
        top_products = (date_filter(db.query(ProductDB.name, func.sum(InvoiceItemDB.quantity).label("qty"), func.sum(InvoiceItemDB.quantity * InvoiceItemDB.price_at_sale).label("total"))
                        .join(InvoiceItemDB, ProductDB.id == InvoiceItemDB.product_id)
                        .join(InvoiceDB, InvoiceDB.id == InvoiceItemDB.invoice_id), InvoiceDB, start_date, end_date)
                        .group_by(ProductDB.name).order_by(func.sum(InvoiceItemDB.quantity).desc()).limit(10).all())
        top_customers = (date_filter(db.query(CustomerDB.name, func.sum(InvoiceDB.total_amount).label("total"))
                         .join(InvoiceDB, InvoiceDB.customer_id == CustomerDB.id), InvoiceDB, start_date, end_date)
                         .group_by(CustomerDB.name).order_by(func.sum(InvoiceDB.total_amount).desc()).limit(10).all())
        return {"company": comp_name, "title": "تقرير المبيعات الشامل", "date": date_str, "count": count, "cash": cash, "mada": mada, "credit": credit, "vat": vat, "discount": discount, "sales_before_tax": sales_before_tax, "gross_sales": gross_total, "returns": returns_total, "net_sales": gross_total - returns_total, "total": gross_total, "avg_invoice": avg, "highest_invoice": max_invoice, "lowest_invoice": min_invoice, "top_products": [{"name": n, "qty": float(q or 0), "total": float(t or 0)} for n, q, t in top_products], "top_customers": [{"name": n, "total": float(t or 0)} for n, t in top_customers]}

    elif type == "purchases":
        purchases = po_query().options(joinedload(PurchaseDB.supplier), selectinload(PurchaseDB.items)).all()
        purchase_returns = poret_query().all()
        returns_total = sum(r.total_returned or 0.0 for r in purchase_returns)
        returns_qty = sum(r.returned_items_count or 0.0 for r in purchase_returns)
        total = sum(p.total_amount or 0.0 for p in purchases)
        net_total = total - returns_total
        count = len(purchases)
        total_qty = sum(sum(i.quantity or 0.0 for i in p.items) for p in purchases)
        net_qty = total_qty - returns_qty
        avg = total / count if count else 0.0
        cash = sum(p.total_amount or 0.0 for p in purchases if normalize_payment_method(p.payment_method) == "Cash")
        mada = sum(p.total_amount or 0.0 for p in purchases if normalize_payment_method(p.payment_method) == "Mada")
        credit = sum(p.total_amount or 0.0 for p in purchases if normalize_payment_method(p.payment_method) == "Credit")
        paid = sum(p.paid_amount or 0.0 for p in purchases)
        due = sum(p.due_amount or 0.0 for p in purchases)
        top_supplier = (db.query(SupplierDB.name, func.sum(PurchaseDB.total_amount).label("total")).join(PurchaseDB, PurchaseDB.supplier_id == SupplierDB.id).group_by(SupplierDB.name).order_by(func.sum(PurchaseDB.total_amount).desc()).first())
        top_items = (date_filter(db.query(ProductDB.name, func.sum(PurchaseItemDB.quantity).label("qty"), func.sum(PurchaseItemDB.quantity * PurchaseItemDB.cost_price).label("total")).join(PurchaseItemDB, ProductDB.id == PurchaseItemDB.product_id).join(PurchaseDB, PurchaseDB.id == PurchaseItemDB.purchase_id), PurchaseDB, start_date, end_date).group_by(ProductDB.name).order_by(func.sum(PurchaseItemDB.quantity).desc()).limit(10).all())
        last_purchases = [{"uuid": p.uuid, "purchase_number": p.purchase_number or p.id + 5000, "supplier_name": p.supplier.name if p.supplier else "---", "timestamp": p.timestamp.isoformat(), "total_amount": p.total_amount or 0.0, "payment_method": p.payment_method, "payment_method_label": payment_method_label(p.payment_method), "payment_status": p.payment_status or "Paid", "paid_amount": p.paid_amount or 0.0, "due_amount": p.due_amount or 0.0, "items_count": len(p.items or [])} for p in sorted(purchases, key=lambda x: x.timestamp, reverse=True)[:20]]
        return {"company": comp_name, "title": "تقرير المشتريات الشامل", "date": date_str, "count": count, "total": total, "purchase_returns_total": returns_total, "net_total": net_total, "cash": cash, "mada": mada, "credit": credit, "paid": paid, "due": due, "avg_invoice": avg, "total_qty": total_qty, "purchase_returns_qty": returns_qty, "net_qty": net_qty, "top_supplier": top_supplier[0] if top_supplier else "-", "top_items": [{"name": n, "qty": float(q or 0), "total": float(t or 0)} for n, q, t in top_items], "last_purchases": last_purchases}

    elif type == "purchase_returns":
        rows = poret_query().options(joinedload(PurchaseReturnDB.supplier), joinedload(PurchaseReturnDB.purchase), selectinload(PurchaseReturnDB.items).joinedload(PurchaseReturnItemDB.product)).order_by(desc(PurchaseReturnDB.timestamp)).all()
        total_returned = sum(r.total_returned or 0.0 for r in rows)
        total_qty = sum(r.returned_items_count or 0.0 for r in rows)
        top_items = (date_filter(db.query(ProductDB.name, func.sum(PurchaseReturnItemDB.quantity).label("qty"), func.sum(PurchaseReturnItemDB.line_total).label("total")).join(PurchaseReturnItemDB, ProductDB.id == PurchaseReturnItemDB.product_id).join(PurchaseReturnDB, PurchaseReturnDB.id == PurchaseReturnItemDB.purchase_return_id), PurchaseReturnDB, start_date, end_date).group_by(ProductDB.name).order_by(func.sum(PurchaseReturnItemDB.quantity).desc()).limit(10).all())
        return {"company": comp_name, "title": "تقرير مرتجعات الشراء", "date": date_str, "count": len(rows), "total": total_returned, "total_qty": total_qty, "items": [{"purchase_return_number": r.purchase_return_number or r.id + 8000, "purchase_number": (r.purchase.purchase_number or r.purchase.id + 5000) if r.purchase else "-", "supplier": r.supplier.name if r.supplier else "---", "timestamp": r.timestamp.isoformat(), "qty": r.returned_items_count or 0.0, "total": r.total_returned or 0.0, "notes": r.notes} for r in rows[:150]], "top_items": [{"name": n, "qty": float(q or 0.0), "total": float(t or 0.0)} for n, q, t in top_items]}

    elif type == "inventory":
        products = db.query(ProductDB).filter(ProductDB.is_active == True).all()
        total_val = sum((p.stock_quantity or 0) * (p.cost_price or 0) for p in products if (p.stock_quantity or 0) > 0)
        total_retail = sum((p.stock_quantity or 0) * (p.price or 0) for p in products if (p.stock_quantity or 0) > 0)
        low_stock = [p for p in products if 0 < (p.stock_quantity or 0) <= 5]
        out_stock = [p for p in products if (p.stock_quantity or 0) <= 0]
        since = get_utc_now() - datetime.timedelta(days=90)
        sold_recent_rows = db.query(InvoiceItemDB.product_id).join(InvoiceDB).filter(InvoiceDB.timestamp >= since).distinct().all()
        sold_recent_ids = {r[0] for r in sold_recent_rows}
        stale = [p for p in products if p.id not in sold_recent_ids and (p.stock_quantity or 0) > 0]
        top_selling = (db.query(ProductDB.name, func.sum(InvoiceItemDB.quantity).label("qty"))
                       .join(InvoiceItemDB, ProductDB.id == InvoiceItemDB.product_id)
                       .join(InvoiceDB, InvoiceDB.id == InvoiceItemDB.invoice_id)
                       .group_by(ProductDB.name).order_by(func.sum(InvoiceItemDB.quantity).desc()).limit(10).all())
        items = [{"name": p.name, "barcode": p.barcode, "category": p.category, "qty": p.stock_quantity, "cost": p.cost_price, "price": p.price, "total_cost": (p.stock_quantity or 0) * (p.cost_price or 0)} for p in products]
        return {"company": comp_name, "title": "تقرير تقييم المخزون (Inventory Valuation)", "date": date_str, "products_count": len(products), "total_cost_value": total_val, "total_retail_value": total_retail, "low_stock_count": len(low_stock), "out_stock_count": len(out_stock), "stale_count": len(stale), "low_stock_items": [{"name": p.name, "qty": p.stock_quantity} for p in low_stock[:20]], "out_stock_items": [{"name": p.name, "qty": p.stock_quantity} for p in out_stock[:20]], "stale_items": [{"name": p.name, "qty": p.stock_quantity} for p in stale[:20]], "top_selling": [{"name": n, "qty": float(q or 0)} for n, q in top_selling], "items": items}

    elif type == "returns":
        returns = ret_query().options(selectinload(ReturnDB.items).selectinload(ReturnItemDB.product), joinedload(ReturnDB.original_invoice)).all()
        total_returned = sum(r.total_returned or 0.0 for r in returns)
        vat_returned = 0.0
        total_items_returned = sum(r.total_return_qty or r.returned_items_count or 0.0 for r in returns)
        unique_items = sum(r.unique_products_count or len({i.product_id for i in r.items}) for r in returns)
        sales_total = sum(i.total_amount or 0.0 for i in inv_query().all())
        ratio = (total_returned / sales_total * 100.0) if sales_total else 0.0
        top_returned = (date_filter(db.query(ProductDB.name, func.sum(ReturnItemDB.quantity).label("qty"), func.sum(ReturnItemDB.line_total).label("total"))
                        .join(ReturnItemDB, ProductDB.id == ReturnItemDB.product_id)
                        .join(ReturnDB, ReturnDB.id == ReturnItemDB.return_id), ReturnDB, start_date, end_date)
                        .group_by(ProductDB.name).order_by(func.sum(ReturnItemDB.quantity).desc()).limit(10).all())
        return {"company": comp_name, "title": "تقرير المرتجعات", "date": date_str, "count": len(returns), "unique_items": unique_items, "total": total_returned, "vat": vat_returned, "total_items": total_items_returned, "return_ratio": ratio, "top_returned_product": top_returned[0][0] if top_returned else "-", "top_returned": [{"name": n, "qty": float(q or 0), "total": float(t or 0)} for n, q, t in top_returned]}

    elif type == "pnl":
        invoices = inv_query().all(); returns = ret_query().all()
        expenses = date_filter(db.query(GeneralExpenseDB), GeneralExpenseDB, start_date, end_date).all()
        salaries = date_filter(db.query(SalaryPaymentDB), SalaryPaymentDB, start_date, end_date).all()
        damages = date_filter(db.query(InventoryAdjustmentDB).filter(InventoryAdjustmentDB.adjustment_type == "Damage"), InventoryAdjustmentDB, start_date, end_date).all()
        gross_sales = sum((i.total_amount or 0.0) for i in invoices)
        discounts = sum(i.discount_amount or 0.0 for i in invoices)
        cogs = sum(i.total_cost or 0.0 for i in invoices)
        total_returns = sum((r.total_returned or 0.0) for r in returns)
        returned_cogs = sum(sum((ri.cost_at_sale or 0.0) * (ri.quantity or 0.0) for ri in r.items) for r in returns)
        net_sales = gross_sales - total_returns
        net_cogs = max(cogs - returned_cogs, 0.0)
        gross_profit = net_sales - net_cogs
        total_exp = sum(e.amount or 0.0 for e in expenses)
        total_sal = sum(s.base_amount or 0.0 for s in salaries)
        total_damages = sum(abs((d.new_qty or 0.0) - (d.old_qty or 0.0)) * (d.cost_price or 0.0) for d in damages)
        total_opex = total_exp + total_sal + total_damages
        net_profit = gross_profit - total_opex
        return {"company": comp_name, "title": "قائمة الدخل والأرباح (P&L)", "date": date_str, "gross_sales": gross_sales, "returns": total_returns, "discounts": discounts, "net_sales": net_sales, "cogs": net_cogs, "gross_profit": gross_profit, "expenses": total_exp, "salaries": total_sal, "damages": total_damages, "total_opex": total_opex, "net_profit": net_profit}

    elif type == "customers":
        customers_query = db.query(CustomerDB)
        if report_name_filter:
            customers_query = customers_query.filter((CustomerDB.name.like(f"%{report_name_filter}%")) | (CustomerDB.phone.like(f"%{report_name_filter}%")))
        customers = customers_query.order_by(desc(CustomerDB.balance), CustomerDB.name).all()
        customer_ids = [c.id for c in customers]
        top_query = date_filter(db.query(CustomerDB.name, func.sum(InvoiceDB.total_amount).label("total"), func.max(InvoiceDB.timestamp).label("last_purchase")).join(InvoiceDB, InvoiceDB.customer_id == CustomerDB.id), InvoiceDB, start_date, end_date)
        if report_name_filter:
            top_query = top_query.filter((CustomerDB.name.like(f"%{report_name_filter}%")) | (CustomerDB.phone.like(f"%{report_name_filter}%")))
        top_customers = top_query.group_by(CustomerDB.name).order_by(func.sum(InvoiceDB.total_amount).desc()).limit(20).all()
        invoices_q = inv_query().options(joinedload(InvoiceDB.customer))
        ledger_q = date_filter(db.query(CustomerLedgerDB).options(joinedload(CustomerLedgerDB.customer)), CustomerLedgerDB, start_date, end_date)
        if report_name_filter:
            if customer_ids:
                invoices_q = invoices_q.filter(InvoiceDB.customer_id.in_(customer_ids))
                ledger_q = ledger_q.filter(CustomerLedgerDB.customer_id.in_(customer_ids))
            else:
                invoices_q = invoices_q.filter(False); ledger_q = ledger_q.filter(False)
        invoice_rows = invoices_q.order_by(desc(InvoiceDB.timestamp)).limit(100).all()
        ledger_rows = ledger_q.order_by(desc(CustomerLedgerDB.timestamp)).limit(150).all()
        return {"company": comp_name, "title": "تقرير العملاء" + (f" - {report_name_filter}" if report_name_filter else ""), "date": date_str, "filter_name": report_name_filter, "count": len(customers), "total_balance": sum(c.balance or 0.0 for c in customers), "total_credit_limit": sum(c.credit_limit or 0.0 for c in customers), "items": [{"id": c.id, "name": c.name, "phone": c.phone, "balance": c.balance or 0.0, "credit_limit": c.credit_limit or 0.0, "points": c.points or 0, "is_active": bool(c.is_active), "last_purchase": c.last_purchase_at.isoformat() if c.last_purchase_at else None} for c in customers], "top_customers": [{"name": n, "total": float(t or 0), "last_purchase": lp.isoformat() if lp else None} for n, t, lp in top_customers], "invoices": [{"invoice_number": ensure_invoice_number(i), "customer": i.customer.name if i.customer else "عميل نقدي", "date": i.timestamp.isoformat(), "payment": payment_method_label(i.payment_method), "total": i.total_amount or 0.0, "paid": i.paid_amount or 0.0, "due": i.due_amount or 0.0} for i in invoice_rows], "ledger": [{"date": r.timestamp.isoformat(), "customer": r.customer.name if r.customer else "-", "movement_type": r.movement_type, "debit": r.debit or 0.0, "credit": r.credit or 0.0, "balance_after": r.balance_after or 0.0, "notes": r.notes} for r in ledger_rows]}

    elif type == "suppliers":
        suppliers_query = db.query(SupplierDB)
        if report_name_filter:
            suppliers_query = suppliers_query.filter((SupplierDB.name.like(f"%{report_name_filter}%")) | (SupplierDB.company.like(f"%{report_name_filter}%")) | (SupplierDB.phone.like(f"%{report_name_filter}%")))
        suppliers = suppliers_query.order_by(desc(SupplierDB.balance), SupplierDB.name).all()
        supplier_ids = [sup.id for sup in suppliers]
        rows_q = date_filter(db.query(SupplierDB.id, SupplierDB.name, func.sum(PurchaseDB.total_amount).label("total"), func.sum(PurchaseDB.paid_amount).label("paid"), func.sum(PurchaseDB.due_amount).label("due"), func.avg(PurchaseDB.total_amount).label("avg"), func.max(PurchaseDB.timestamp).label("last")).join(PurchaseDB, PurchaseDB.supplier_id == SupplierDB.id), PurchaseDB, start_date, end_date)
        if report_name_filter:
            rows_q = rows_q.filter((SupplierDB.name.like(f"%{report_name_filter}%")) | (SupplierDB.company.like(f"%{report_name_filter}%")) | (SupplierDB.phone.like(f"%{report_name_filter}%")))
        rows = rows_q.group_by(SupplierDB.id, SupplierDB.name).order_by(func.sum(PurchaseDB.total_amount).desc()).all()
        supplier_map = {sid: {"name": n, "total": float(t or 0), "paid": float(pd or 0), "due": float(d or 0), "avg_invoice": float(a or 0), "last_purchase": last.isoformat() if last else None} for sid, n, t, pd, d, a, last in rows}
        items = []
        for sup in suppliers:
            base = supplier_map.get(sup.id, {"name": sup.name, "total": 0.0, "paid": 0.0, "due": 0.0, "avg_invoice": 0.0, "last_purchase": sup.last_purchase_at.isoformat() if sup.last_purchase_at else None})
            base.update({"id": sup.id, "phone": sup.phone, "company_name": sup.company, "balance": sup.balance or 0.0, "credit_limit": sup.credit_limit or 0.0, "is_active": bool(sup.is_active)})
            items.append(base)
        purchases_q = po_query().options(joinedload(PurchaseDB.supplier))
        ledger_q = date_filter(db.query(SupplierLedgerDB).options(joinedload(SupplierLedgerDB.supplier)), SupplierLedgerDB, start_date, end_date)
        if report_name_filter:
            if supplier_ids:
                purchases_q = purchases_q.filter(PurchaseDB.supplier_id.in_(supplier_ids))
                ledger_q = ledger_q.filter(SupplierLedgerDB.supplier_id.in_(supplier_ids))
            else:
                purchases_q = purchases_q.filter(False); ledger_q = ledger_q.filter(False)
        purchase_rows = purchases_q.order_by(desc(PurchaseDB.timestamp)).limit(100).all()
        ledger_rows = ledger_q.order_by(desc(SupplierLedgerDB.timestamp)).limit(150).all()
        return {"company": comp_name, "title": "تقرير الموردين" + (f" - {report_name_filter}" if report_name_filter else ""), "date": date_str, "filter_name": report_name_filter, "count": len(suppliers), "total_balance": sum(sup.balance or 0.0 for sup in suppliers), "total_purchases": sum(i["total"] for i in items), "total_paid": sum(i["paid"] for i in items), "total_due": sum(i["due"] for i in items), "items": items, "purchases": [{"purchase_number": p.purchase_number or p.id + 5000, "supplier": p.supplier.name if p.supplier else "-", "date": p.timestamp.isoformat(), "payment": payment_method_label(p.payment_method), "status": p.payment_status or "Paid", "total": p.total_amount or 0.0, "paid": p.paid_amount or 0.0, "due": p.due_amount or 0.0} for p in purchase_rows], "ledger": [{"date": r.timestamp.isoformat(), "supplier": r.supplier.name if r.supplier else "-", "movement_type": r.movement_type, "debit": r.debit or 0.0, "credit": r.credit or 0.0, "balance_after": r.balance_after or 0.0, "notes": r.notes} for r in ledger_rows]}

    elif type == "supplier_accounts":
        suppliers_query = db.query(SupplierDB)
        if report_name_filter:
            suppliers_query = suppliers_query.filter((SupplierDB.name.like(f"%{report_name_filter}%")) | (SupplierDB.company.like(f"%{report_name_filter}%")) | (SupplierDB.phone.like(f"%{report_name_filter}%")))
        suppliers = suppliers_query.order_by(desc(SupplierDB.balance), SupplierDB.name).all()
        supplier_ids = [sup.id for sup in suppliers]
        ledger_query = date_filter(db.query(SupplierLedgerDB).options(joinedload(SupplierLedgerDB.supplier)), SupplierLedgerDB, start_date, end_date)
        if report_name_filter:
            ledger_query = ledger_query.filter(SupplierLedgerDB.supplier_id.in_(supplier_ids)) if supplier_ids else ledger_query.filter(False)
        ledger_rows = ledger_query.order_by(desc(SupplierLedgerDB.timestamp)).limit(200).all()
        now = get_utc_now()
        credit_q = po_query().filter(PurchaseDB.due_amount > 0).options(joinedload(PurchaseDB.supplier))
        if report_name_filter:
            credit_q = credit_q.filter(PurchaseDB.supplier_id.in_(supplier_ids)) if supplier_ids else credit_q.filter(False)
        credit_purchases = credit_q.all()
        aging = {"0_30": 0.0, "31_60": 0.0, "61_90": 0.0, "over_90": 0.0}
        for po in credit_purchases:
            days = (now - po.timestamp).days
            amount = po.due_amount or 0.0
            if days <= 30: aging["0_30"] += amount
            elif days <= 60: aging["31_60"] += amount
            elif days <= 90: aging["61_90"] += amount
            else: aging["over_90"] += amount
        return {
            "company": comp_name, "title": "تقرير حسابات الموردين والشراء الآجل" + (f" - {report_name_filter}" if report_name_filter else ""), "date": date_str, "filter_name": report_name_filter,
            "suppliers_count": len(suppliers),
            "total_supplier_balance": sum(s.balance or 0.0 for s in suppliers),
            "aging": aging,
            "suppliers": [{"id": s.id, "name": s.name, "phone": s.phone, "company_name": s.company, "balance": s.balance or 0.0} for s in suppliers],
            "ledger": [{
                "timestamp": r.timestamp.isoformat(),
                "supplier": r.supplier.name if r.supplier else "-",
                "movement_type": r.movement_type,
                "debit": r.debit or 0.0,
                "credit": r.credit or 0.0,
                "balance_after": r.balance_after or 0.0,
                "payment_method_label": payment_method_label(r.payment_method),
                "notes": r.notes
            } for r in ledger_rows]
        }

    elif type in ["hr", "employees"]:
        emp_query = db.query(EmployeeDB)
        if report_name_filter:
            emp_query = emp_query.filter((EmployeeDB.name.like(f"%{report_name_filter}%")) | (EmployeeDB.phone.like(f"%{report_name_filter}%")))
        employees = emp_query.order_by(EmployeeDB.name).all()
        employee_ids = [e.id for e in employees]
        salaries_q = date_filter(db.query(SalaryPaymentDB).options(joinedload(SalaryPaymentDB.employee)), SalaryPaymentDB, start_date, end_date)
        advances_q = date_filter(db.query(EmployeeAdvanceDB).options(joinedload(EmployeeAdvanceDB.employee)), EmployeeAdvanceDB, start_date, end_date)
        if report_name_filter:
            if employee_ids:
                salaries_q = salaries_q.filter(SalaryPaymentDB.employee_id.in_(employee_ids))
                advances_q = advances_q.filter(EmployeeAdvanceDB.employee_id.in_(employee_ids))
            else:
                salaries_q = salaries_q.filter(False); advances_q = advances_q.filter(False)
        salaries = salaries_q.order_by(desc(SalaryPaymentDB.timestamp)).all()
        advances = advances_q.order_by(desc(EmployeeAdvanceDB.timestamp)).all()
        total_salaries = sum(sal.base_amount or 0.0 for sal in salaries)
        total_advances = sum(adv.amount or 0.0 for adv in advances)
        deducted = sum(sal.deducted_advances or 0.0 for sal in salaries)
        net_paid = sum(sal.net_paid or 0.0 for sal in salaries)
        active_count = sum(1 for e in employees if e.is_active)
        pending_advances = sum((adv.amount or 0.0) for adv in advances if not adv.is_deducted)
        return {"company": comp_name, "title": "تقرير الرواتب وشؤون الموظفين" + (f" - {report_name_filter}" if report_name_filter else ""), "date": date_str, "filter_name": report_name_filter, "employees_count": len(employees), "active_employees_count": active_count, "salaries_count": len(salaries), "total_salaries": total_salaries, "total_advances": total_advances, "pending_advances": pending_advances, "deductions": deducted, "net_paid": net_paid, "employees": [{"id": e.id, "name": e.name, "phone": e.phone, "base_salary": e.base_salary or 0.0, "is_active": bool(e.is_active), "join_date": e.join_date.isoformat() if e.join_date else None} for e in employees], "salary_payments": [{"id": sal.id, "employee_name": sal.employee.name if sal.employee else "-", "month_year": sal.month_year, "base_amount": sal.base_amount or 0.0, "deducted_advances": sal.deducted_advances or 0.0, "net_paid": sal.net_paid or 0.0, "timestamp": sal.timestamp.isoformat() if sal.timestamp else None} for sal in salaries], "advances": [{"id": adv.id, "employee_name": adv.employee.name if adv.employee else "-", "amount": adv.amount or 0.0, "notes": adv.notes, "is_deducted": bool(adv.is_deducted), "timestamp": adv.timestamp.isoformat() if adv.timestamp else None} for adv in advances]}

    elif type == "credit_sales":
        invoices = inv_query().filter(InvoiceDB.payment_method.in_(["Credit", "credit", "آجل", "اجل", "OnAccount"])).options(joinedload(InvoiceDB.customer)).all()
        total_credit = sum(i.total_amount or 0.0 for i in invoices)
        paid = sum(i.paid_amount or 0.0 for i in invoices)
        due = sum(i.due_amount or 0.0 for i in invoices)
        now = get_utc_now()
        aging = {"0_30": 0.0, "31_60": 0.0, "61_90": 0.0, "over_90": 0.0}
        for i in invoices:
            days = (now - i.timestamp).days
            amount = i.due_amount or 0.0
            if days <= 30: aging["0_30"] += amount
            elif days <= 60: aging["31_60"] += amount
            elif days <= 90: aging["61_90"] += amount
            else: aging["over_90"] += amount
        return {"company": comp_name, "title": "تقرير المبيعات الآجلة وأعمار الديون", "date": date_str, "count": len(invoices), "total_credit_sales": total_credit, "paid": paid, "remaining": due, "aging": aging, "items": [{"invoice_number": ensure_invoice_number(i), "customer": i.customer.name if i.customer else "-", "total": i.total_amount or 0.0, "paid": i.paid_amount or 0.0, "due": i.due_amount or 0.0, "date": i.timestamp.isoformat()} for i in invoices]}

    elif type == "expenses":
        exps = date_filter(db.query(GeneralExpenseDB), GeneralExpenseDB, start_date, end_date).order_by(GeneralExpenseDB.timestamp).all()
        total = sum(e.amount or 0.0 for e in exps)
        items = [{"date": e.timestamp.strftime("%Y-%m-%d"), "category": e.category, "amount": e.amount, "notes": e.notes} for e in exps]
        return {"company": comp_name, "title": "تقرير المصروفات التشغيلية", "date": date_str, "total": total, "items": items}

    elif type == "damages":
        damages = date_filter(db.query(InventoryAdjustmentDB).options(joinedload(InventoryAdjustmentDB.product)).filter(InventoryAdjustmentDB.adjustment_type == "Damage"), InventoryAdjustmentDB, start_date, end_date).all()
        total_loss = sum(abs((d.new_qty or 0.0) - (d.old_qty or 0.0)) * (d.cost_price or 0.0) for d in damages)
        items = [{"date": d.timestamp.strftime("%Y-%m-%d"), "product_id": d.product_id, "name": d.product.name if d.product else "محذوف", "qty_lost": abs((d.new_qty or 0.0) - (d.old_qty or 0.0)), "cost_price": d.cost_price, "loss": abs((d.new_qty or 0.0) - (d.old_qty or 0.0)) * (d.cost_price or 0.0), "notes": d.notes} for d in damages]
        return {"company": comp_name, "title": "تقرير التوالف والخسائر", "date": date_str, "total_loss": total_loss, "items": items}

    raise HTTPException(400, "نوع التقرير غير مدعوم")

@app.get("/api/pos/finance/expenses")
async def get_general_expenses(db: Session = Depends(get_db)):
    exps = db.query(GeneralExpenseDB).order_by(desc(GeneralExpenseDB.timestamp)).all()
    return [{"id": e.id, "category": e.category, "amount": e.amount, "notes": e.notes, "timestamp": e.timestamp.isoformat()} for e in exps]

@app.post("/api/pos/finance/expenses")
async def create_general_expense(req: GeneralExpenseCreate, db: Session = Depends(get_db)):
    db.add(GeneralExpenseDB(**req.model_dump())); db.commit(); return {"message": "تم حفظ المصروف"}

@app.get("/api/pos/finance/employees")
async def get_employees(q: str = "", include_inactive: bool = False, db: Session = Depends(get_db)):
    query = db.query(EmployeeDB)
    if not include_inactive:
        query = query.filter(EmployeeDB.is_active == True)
    if q:
        query = query.filter((EmployeeDB.name.like(f"%{q}%")) | (EmployeeDB.phone.like(f"%{q}%")))
    emps = query.order_by(EmployeeDB.name).all()
    return [{"id": e.id, "name": e.name, "phone": e.phone, "base_salary": e.base_salary or 0.0, "is_active": bool(e.is_active), "join_date": e.join_date.isoformat() if e.join_date else None} for e in emps]

@app.post("/api/pos/finance/employees")
async def create_employee(req: EmployeeCreate, db: Session = Depends(get_db)):
    emp = EmployeeDB(**req.model_dump())
    db.add(emp); db.commit(); return {"message": "تمت إضافة الموظف", "id": emp.id}

@app.put("/api/pos/finance/employees/{employee_id}")
async def update_employee(employee_id: int, req: EmployeeUpdate, db: Session = Depends(get_db)):
    emp = db.query(EmployeeDB).filter(EmployeeDB.id == employee_id).first()
    if not emp:
        raise HTTPException(404, "الموظف غير موجود")
    emp.name = req.name
    emp.phone = req.phone
    emp.base_salary = float(req.base_salary or 0.0)
    emp.is_active = bool(req.is_active)
    db.commit()
    return {"message": "تم تحديث بيانات الموظف"}

@app.delete("/api/pos/finance/employees/{employee_id}")
async def delete_employee(employee_id: int, db: Session = Depends(get_db)):
    emp = db.query(EmployeeDB).filter(EmployeeDB.id == employee_id).first()
    if not emp:
        raise HTTPException(404, "الموظف غير موجود")
    has_salary = db.query(SalaryPaymentDB.id).filter(SalaryPaymentDB.employee_id == employee_id).first() is not None
    has_advance = db.query(EmployeeAdvanceDB.id).filter(EmployeeAdvanceDB.employee_id == employee_id).first() is not None
    if has_salary or has_advance:
        emp.is_active = False
        db.commit()
        return {"message": "تم إيقاف الموظف للحفاظ على الرواتب والسلف القديمة", "soft_deleted": True}
    db.delete(emp)
    db.commit()
    return {"message": "تم حذف الموظف", "soft_deleted": False}

@app.get("/api/pos/finance/advances")
async def get_advances(db: Session = Depends(get_db)):
    advs = db.query(EmployeeAdvanceDB).order_by(desc(EmployeeAdvanceDB.timestamp)).all()
    return [{"id": a.id, "employee_name": a.employee.name, "amount": a.amount, "notes": a.notes, "is_deducted": a.is_deducted, "timestamp": a.timestamp.isoformat()} for a in advs if a.employee]

@app.post("/api/pos/finance/advances")
async def create_advance(req: AdvanceCreate, db: Session = Depends(get_db)):
    db.add(EmployeeAdvanceDB(**req.model_dump())); db.commit(); return {"message": "تم تسجيل السحبية"}

@app.get("/api/pos/finance/salaries")
async def get_salaries(db: Session = Depends(get_db)):
    sals = db.query(SalaryPaymentDB).order_by(desc(SalaryPaymentDB.timestamp)).all()
    return [{"id": s.id, "employee_name": s.employee.name, "month_year": s.month_year, "base_amount": s.base_amount, "deducted_advances": s.deducted_advances, "net_paid": s.net_paid, "timestamp": s.timestamp.isoformat()} for s in sals if s.employee]

@app.post("/api/pos/finance/salaries/process")
async def process_salary(req: ProcessSalaryReq, db: Session = Depends(get_db)):
    emp = db.query(EmployeeDB).filter(EmployeeDB.id == req.employee_id).first()
    if not emp: raise HTTPException(404, "الموظف غير موجود")
    if db.query(SalaryPaymentDB).filter(SalaryPaymentDB.employee_id == req.employee_id, SalaryPaymentDB.month_year == req.month_year).first(): raise HTTPException(400, "تم صرف راتب هذا الشهر مسبقاً لهذا الموظف")
    advances = db.query(EmployeeAdvanceDB).filter(EmployeeAdvanceDB.employee_id == req.employee_id, EmployeeAdvanceDB.is_deducted == False).all()
    total_adv = sum(a.amount for a in advances); net_paid = emp.base_salary - total_adv
    db.add(SalaryPaymentDB(employee_id=emp.id, month_year=req.month_year, base_amount=emp.base_salary, deducted_advances=total_adv, net_paid=net_paid))
    for a in advances: a.is_deducted = True
    db.commit()
    return {"message": f"تم صرف الراتب بنجاح. الصافي المدفوع: {net_paid}", "net_paid": net_paid}

@app.websocket("/ws/pos")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True: await websocket.receive_text()
    except: manager.disconnect(websocket)

@app.get("/", response_class=HTMLResponse)
def get_ui():
    html_content = """
    <!DOCTYPE html>
    <html dir="rtl" lang="ar">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
        <title>بوتيك الورد | نظام ERP</title>
        <script src="https://cdn.tailwindcss.com"></script>
        <script src="https://unpkg.com/lucide@latest"></script>
        <link href="https://fonts.googleapis.com/css2?family=Tajawal:wght@400;500;700;800;900&display=swap" rel="stylesheet">
        
        <script>
            window.tailwind = window.tailwind || {};
            tailwind.config = { theme: { extend: { colors: { odoo: { primary: '#2d3748', secondary: '#0d9488', bg: '#f1f5f9', nav: '#ffffff', border: '#e2e8f0', active: '#f0fdfa' } } } } }
        </script>
        
        <style>
            body { font-family: 'Tajawal', sans-serif; background-color: #f1f5f9; color: #334155; overflow: hidden; }
            .hide-scrollbar::-webkit-scrollbar { display: none; }
            .app-overlay { background: rgba(15, 23, 42, 0.95); backdrop-filter: blur(8px); z-index: 9999; }
            .app-icon { transition: transform 0.2s, box-shadow 0.2s; cursor: pointer; }
            .app-icon:hover { transform: translateY(-5px) scale(1.05); }
            .odoo-card { background: white; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden; box-shadow: 0 2px 4px rgba(0,0,0,0.05); transition: transform 0.1s; cursor: pointer; display: flex; flex-direction: column; }
            .odoo-card:active { transform: scale(0.96); background-color: #f8fafc; }
            .odoo-card-img { background: #f8fafc; display: flex; align-items: center; justify-content: center; height: 80px; color: #94a3b8; border-bottom: 1px solid #f1f5f9; }
            .numpad-btn { background: white; border: 1px solid #e2e8f0; border-radius: 6px; font-size: 1.25rem; font-weight: 800; color: #334155; display: flex; align-items: center; justify-content: center; transition: all 0.1s; cursor: pointer; box-shadow: 0 1px 2px rgba(0,0,0,0.05); }
            .numpad-btn:active { background: #e2e8f0; transform: scale(0.95); }
            .numpad-mode { background: #f8fafc; color: #64748b; font-size: 0.9rem; }
            .numpad-mode.active { background: #0d9488; color: white; border-color: #0d9488; }
            .cart-item { cursor: pointer; transition: background 0.1s; border-left: 4px solid transparent; }
            .cart-item.active { background: #f0fdfa; border-left-color: #0d9488; }
            
            /* Print Specific Styles - Fixes for 1 page layout and specific printer setups */
            @media print {
                @page { size: A4; margin: 0.5cm; }
                body * { visibility: hidden !important; }
                .print-active, .print-active * { visibility: visible !important; }
                .print-active { position: absolute; left: 0; top: 0; width: 100%; margin: 0; padding: 0; box-shadow: none; background: white; min-height: auto; }
                .a4-paper { width: 100% !important; min-height: auto !important; padding: 0.5cm !important; margin: 0 !important; box-shadow: none !important; border: none !important; page-break-after: avoid; }
                .thermal-receipt { width: 100% !important; padding: 0 !important; border: none !important; margin: 0 !important; box-shadow: none !important; }
                .no-print { display: none !important; }
            }
            .a4-paper { width: 210mm; min-height: 297mm; background: white; margin: auto; padding: 15mm; box-shadow: 0 0 10px rgba(0,0,0,0.1); color: black; font-family: 'Tajawal', sans-serif; direction: rtl; box-sizing: border-box; }
            .thermal-receipt { background: #fff; color: #000; width: 320px; padding: 20px; font-family: 'Courier New', monospace; margin: auto; border: 1px solid #ccc; box-shadow: 0 4px 6px -1px rgba(0,0,0,0.1); }
            .thermal-dashed { border-bottom: 1px dashed #000; margin: 10px 0; }
            
            #toast-container { position: fixed; top: 20px; left: 50%; transform: translateX(-50%); z-index: 10000; display: flex; flex-direction: column; gap: 10px; }
            .toast { background: #1e293b; color: white; padding: 12px 24px; border-radius: 8px; font-weight: bold; box-shadow: 0 10px 15px -3px rgba(0,0,0,0.1); opacity: 0; transform: translateY(-20px); transition: all 0.3s; }
            .toast.show { opacity: 1; transform: translateY(0); }
            .toast.error { background: #ef4444; }
            .toast.success { background: #10b981; }
            .toast.info { background: #3b82f6; }
            .skeleton { background: #e2e8f0; position: relative; overflow: hidden; }
            .skeleton::after { content: ''; position: absolute; top: 0; left: 0; right: 0; bottom: 0; background: linear-gradient(90deg, transparent, rgba(255,255,255,0.4), transparent); animation: shimmer 1.5s infinite; transform: translateX(-100%); }
            @keyframes shimmer { 100% { transform: translateX(100%); } }
            .finance-tab { cursor: pointer; transition: all 0.2s; border-bottom: 3px solid transparent; }
            .finance-tab.active { border-bottom-color: #0d9488; color: #0d9488; font-weight: 900; }
            #mainApp { transform-origin: top right; }
        </style>
    </head>
    <body class="h-screen flex flex-col relative selection:bg-odoo-secondary selection:text-white">
        <!-- Audio Elements -->
        <audio id="beepSuccess" src="data:audio/mp3;base64,//NExAAAAANIAAAAAExBTUUzLjEwMKqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq" preload="auto"></audio>
        <audio id="beepError" src="data:audio/mp3;base64,//NExAAAAANIAAAAAExBTUUzLjEwMKqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq" preload="auto"></audio>
        
        <div id="toast-container"></div>
        
        <!-- Login Screen -->
        <div id="loginScreen" class="absolute inset-0 z-[200] flex items-center justify-center bg-slate-900 transition-all duration-500">
            <div class="bg-white w-full max-w-md rounded-2xl p-10 shadow-2xl flex flex-col items-center relative overflow-hidden">
                <div class="absolute top-0 left-0 w-full h-2 bg-gradient-to-r from-pink-400 to-rose-500"></div>
                <div class="w-20 h-20 bg-slate-100 rounded-full flex items-center justify-center mb-4 border-4 border-white shadow-md"><i data-lucide="flower-2" class="w-10 h-10 text-rose-500"></i></div>
                <h1 class="text-5xl font-black mb-1 text-slate-800 tracking-tight">بوتيك الورد</h1>
                <p class="text-slate-500 mb-8 font-bold text-sm bg-slate-100 px-3 py-1 rounded-full">نظام إدارة الموارد ونقاط البيع</p>
                <input type="password" id="pinInput" placeholder="رمز الدخول (1234)" class="w-full bg-slate-50 border border-slate-200 rounded-xl px-4 py-4 text-center text-2xl tracking-[0.5em] mb-6 focus:outline-none focus:border-rose-400 focus:ring-2 focus:ring-rose-200 transition-all font-mono" dir="ltr" autofocus>
                <button onclick="login()" class="w-full bg-slate-800 hover:bg-slate-900 text-white font-bold py-4 rounded-xl transition-all flex justify-center items-center gap-2 text-lg shadow-lg hover:-translate-y-0.5">تسجيل الدخول <i data-lucide="arrow-left" class="w-5 h-5"></i></button>
            </div>
        </div>

        <!-- App Switcher -->
        <div id="appSwitcher" class="fixed inset-0 app-overlay hidden flex flex-col items-center justify-center transition-opacity duration-300 opacity-0">
            <div class="absolute top-6 right-6 text-white text-lg font-bold flex items-center gap-2 cursor-pointer hover:text-red-400 transition" onclick="logout()"><i data-lucide="power" class="w-5 h-5"></i> إقفال النظام (<span id="lblSwitcherUser"></span>)</div>
            <button onclick="closeAppSwitcher()" class="absolute top-6 left-6 text-white hover:text-slate-300 bg-white/10 p-2 rounded-full backdrop-blur-md transition hover:bg-white/20"><i data-lucide="x" class="w-8 h-8"></i></button>
            <div class="grid grid-cols-3 md:grid-cols-4 lg:grid-cols-5 gap-6 md:gap-10 max-w-5xl w-full px-6">
                <div onclick="openApp('pos')" class="app-icon flex flex-col items-center gap-3"><div class="w-24 h-24 bg-gradient-to-br from-teal-400 to-teal-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="monitor" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">نقطة البيع<br><span class="text-xs font-normal text-slate-300">POS</span></span></div>
                <div onclick="openApp('finance')" class="app-icon flex flex-col items-center gap-3 admin-only"><div class="w-24 h-24 bg-gradient-to-br from-amber-500 to-orange-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="wallet" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">المالية والتقارير<br><span class="text-xs font-normal text-slate-300">Finance & HR</span></span></div>
                <div onclick="openApp('purchases')" class="app-icon flex flex-col items-center gap-3 admin-only"><div class="w-24 h-24 bg-gradient-to-br from-blue-500 to-blue-700 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="boxes" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">المخزون والشراء<br><span class="text-xs font-normal text-slate-300">Inventory</span></span></div>
                <div onclick="openApp('quotations')" class="app-icon flex flex-col items-center gap-3"><div class="w-24 h-24 bg-gradient-to-br from-emerald-400 to-emerald-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="file-text" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">عروض الأسعار<br><span class="text-xs font-normal text-slate-300">Quotations</span></span></div>
                <div onclick="openApp('returns')" class="app-icon flex flex-col items-center gap-3"><div class="w-24 h-24 bg-gradient-to-br from-rose-500 to-rose-700 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="corner-down-left" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">المرتجعات<br><span class="text-xs font-normal text-slate-300">Returns</span></span></div>
                <div onclick="openApp('products')" class="app-icon flex flex-col items-center gap-3 admin-only"><div class="w-24 h-24 bg-gradient-to-br from-fuchsia-500 to-pink-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="package-search" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">إدارة البضاعة<br><span class="text-xs font-normal text-slate-300">Products</span></span></div>
                <div onclick="openApp('customers_db')" class="app-icon flex flex-col items-center gap-3"><div class="w-24 h-24 bg-gradient-to-br from-sky-400 to-sky-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="users" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">العملاء<br><span class="text-xs font-normal text-slate-300">CRM</span></span></div>
                <div onclick="openApp('users')" class="app-icon flex flex-col items-center gap-3 admin-only"><div class="w-24 h-24 bg-gradient-to-br from-cyan-500 to-blue-600 rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="user-cog" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">صلاحيات النظام<br><span class="text-xs font-normal text-slate-300">System Users</span></span></div>
                <div onclick="openApp('settings')" class="app-icon flex flex-col items-center gap-3 admin-only"><div class="w-24 h-24 bg-gradient-to-br from-slate-700 to-black rounded-2xl flex items-center justify-center shadow-lg border border-white/20"><i data-lucide="settings" class="w-10 h-10 text-white"></i></div><span class="text-white font-bold text-lg text-center leading-tight">الإعدادات<br><span class="text-xs font-normal text-slate-300">Settings</span></span></div>
            </div>
        </div>

        <div id="mainApp" class="flex-1 flex flex-col h-full hidden opacity-0 transition-opacity duration-500">
            <!-- Header Nav -->
            <header class="bg-white h-14 px-4 flex justify-between items-center z-[60] shrink-0 border-b border-slate-200 shadow-sm relative no-print">
                <div class="flex items-center gap-4 h-full">
                    <button onclick="openAppSwitcher()" class="hover:bg-slate-100 p-2 rounded-lg transition-colors text-slate-600" title="التطبيقات"><i data-lucide="grid" class="w-6 h-6"></i></button>
                    <div class="flex items-center gap-2 font-black text-xl shrink-0 text-slate-800" id="currentAppName">سجل <span class="font-normal text-slate-500 text-sm hidden sm:inline">نقطة البيع (POS)</span></div>
                    <div id="globalSearchContainer" class="relative hidden md:flex items-center w-72 h-9 bg-slate-100 rounded-lg border border-slate-200 px-3 transition-all focus-within:ring-2 focus-within:ring-teal-100 focus-within:border-teal-400"><i data-lucide="search" class="w-4 h-4 text-slate-400 ml-2"></i><input type="text" id="searchBox" onkeyup="handleSearch(event)" placeholder="البحث السريع بالاسم أو الباركود..." class="bg-transparent border-none w-full text-sm focus:outline-none text-slate-700 font-bold"></div>
                </div>
                <div class="flex items-center gap-3 text-sm h-full shrink-0">
                    <div id="uiZoomControls" class="hidden md:flex items-center gap-1 bg-slate-100 border border-slate-200 rounded-lg p-1" title="تكبير وتصغير واجهة النظام">
                        <button onclick="changeAppZoom(-0.1)" class="bg-white hover:bg-slate-50 border border-slate-200 rounded-md px-2 py-1 text-slate-700 font-black flex items-center gap-1" title="عدسة - تصغير"><i data-lucide="zoom-out" class="w-4 h-4"></i><span class="hidden lg:inline">-</span></button>
                        <button onclick="resetAppZoom()" id="zoomPercent" class="min-w-[52px] text-center text-xs font-black text-slate-600 hover:text-teal-700" title="إعادة الحجم 100%">100%</button>
                        <button onclick="changeAppZoom(0.1)" class="bg-white hover:bg-slate-50 border border-slate-200 rounded-md px-2 py-1 text-slate-700 font-black flex items-center gap-1" title="عدسة + تكبير"><i data-lucide="zoom-in" class="w-4 h-4"></i><span class="hidden lg:inline">+</span></button>
                    </div>
                    <div id="shiftStatusBadge" onclick="openShiftModal()" class="cursor-pointer bg-red-50 text-red-600 font-bold px-3 py-1.5 rounded-lg flex items-center gap-1.5 transition hover:bg-red-100 border border-red-200 shadow-sm" title="إدارة الوردية"><i data-lucide="lock" class="w-4 h-4"></i> الوردية مغلقة</div>
                    <div class="w-px h-6 bg-slate-200"></div><div id="wsStatus" class="flex items-center gap-1 text-slate-500" title="حالة الاتصال"><div class="w-2.5 h-2.5 rounded-full bg-slate-300 shadow-inner" id="wsIndicator"></div></div>
                </div>
            </header>

            <div class="flex-1 flex overflow-hidden relative bg-slate-50 no-print">
                
                <!-- POS View -->
                <div id="view-pos" class="app-view flex w-full h-full">
                    <div class="w-full lg:w-[72%] flex flex-col h-full bg-slate-50">
                        <div class="bg-white border-b border-slate-200 p-2 shadow-sm shrink-0 flex items-center justify-between"><div class="flex items-center gap-2 overflow-x-auto hide-scrollbar flex-1" id="categoriesBox"></div><button onclick="openAddProductModal()" class="bg-slate-100 hover:bg-slate-200 text-slate-700 px-3 py-1.5 rounded-lg text-sm font-bold flex items-center gap-1 shrink-0 ml-2 transition border border-slate-200"><i data-lucide="plus" class="w-4 h-4"></i> صنف سريع</button></div>
                        <div class="flex-1 overflow-y-auto p-3 content-start"><div id="skeletonGrid" class="grid grid-cols-3 md:grid-cols-5 lg:grid-cols-6 xl:grid-cols-7 gap-3"><div class="skeleton h-28 rounded-lg"></div><div class="skeleton h-28 rounded-lg"></div><div class="skeleton h-28 rounded-lg"></div></div><div id="productsGrid" class="grid grid-cols-3 md:grid-cols-5 lg:grid-cols-6 xl:grid-cols-7 gap-3 hidden"></div></div>
                    </div>
                    <aside class="w-full lg:w-[28%] bg-white flex flex-col shrink-0 border-r border-slate-200 shadow-2xl z-20 h-[60vh] lg:h-full">
                        <div onclick="openCustomerModal()" class="h-12 border-b border-slate-200 flex items-center justify-between px-4 shrink-0 hover:bg-slate-50 cursor-pointer transition bg-slate-50/50"><div class="flex items-center gap-2 text-slate-700 font-bold text-sm"><i data-lucide="user" class="w-4 h-4 text-teal-600"></i> العميل: <span id="currentCustomerName" class="text-slate-800">عميل نقدي</span></div><i data-lucide="chevron-down" class="w-4 h-4 text-slate-400"></i></div>
                        <div class="flex bg-white border-b border-slate-200 shrink-0 h-10">
                            <button onclick="holdCurrentOrder()" class="flex-1 text-xs font-bold text-slate-600 hover:bg-slate-100 transition border-l border-slate-200 flex justify-center items-center gap-1" title="حفظ كعرض سعر"><i data-lucide="file-text" class="w-4 h-4 text-emerald-500"></i> عرض سعر</button>
                            <button onclick="openApp('quotations')" class="flex-1 text-xs font-bold text-slate-600 hover:bg-slate-100 transition border-l border-slate-200 flex justify-center items-center gap-1 relative"><i data-lucide="list-ordered" class="w-4 h-4 text-blue-500"></i> عروض معلقة</button>
                            <button onclick="clearCart()" class="w-12 flex justify-center items-center text-red-500 hover:bg-red-50 transition" title="مسح السلة (F12)"><i data-lucide="trash-2" class="w-4 h-4"></i></button>
                        </div>
                        <div class="flex-[0.45] min-h-[150px] flex flex-col bg-white border-b border-slate-200"><div class="flex-1 overflow-y-auto" id="cartContainer"><ul id="cartList" class="flex flex-col w-full pb-2"></ul></div>
                        <div class="border-t border-slate-100 px-4 py-2 bg-slate-50 shrink-0">
                            <div class="flex justify-between items-center text-slate-500 text-xs mb-1 font-bold">
                                <button onclick="promptDiscount()" class="bg-white border border-slate-200 px-2 py-1 rounded text-orange-600 hover:bg-orange-50 transition"><i data-lucide="tag" class="w-3 h-3 inline"></i> خصم مالي</button>
                                <span>المجموع بعد الخصم</span>
                            </div>
                            <div id="discountDisplayRow" class="flex justify-between text-orange-500 text-xs font-bold hidden mb-1">
                                <span>الخصم المطبق</span><span id="discountTotal" class="font-mono">-0.00</span>
                            </div>
                            <div class="flex justify-between text-xl font-black text-slate-800 mt-1">
                                <span>الإجمالي</span><span id="grandTotal" class="font-mono text-teal-600">0.00</span>
                            </div>
                        </div></div>
                        <div class="flex-[0.55] flex flex-col bg-slate-100 min-h-[220px]">
                            <div class="flex-1 p-2 flex flex-col justify-center min-h-0"><div class="grid grid-cols-4 grid-rows-4 gap-1.5 sm:gap-2 h-full"><button onclick="numpadPress('1')" class="numpad-btn">1</button><button onclick="numpadPress('2')" class="numpad-btn">2</button><button onclick="numpadPress('3')" class="numpad-btn">3</button><button onclick="setNumpadMode('qty')" id="mode-qty" class="numpad-btn numpad-mode active shadow-none">الكمية</button><button onclick="numpadPress('4')" class="numpad-btn">4</button><button onclick="numpadPress('5')" class="numpad-btn">5</button><button onclick="numpadPress('6')" class="numpad-btn">6</button><div class="numpad-btn bg-slate-100 border-none cursor-default shadow-none"></div><button onclick="numpadPress('7')" class="numpad-btn">7</button><button onclick="numpadPress('8')" class="numpad-btn">8</button><button onclick="numpadPress('9')" class="numpad-btn">9</button><button onclick="setNumpadMode('price')" id="mode-price" class="numpad-btn numpad-mode shadow-none">السعر</button><button onclick="numpadPress('+/-')" class="numpad-btn text-slate-400 font-normal">+/-</button><button onclick="numpadPress('0')" class="numpad-btn">0</button><button onclick="numpadPress('.')" class="numpad-btn font-serif text-xl">.</button><button onclick="numpadPress('backspace')" class="numpad-btn bg-slate-200 border-none hover:bg-slate-300 shadow-none"><i data-lucide="delete" class="w-5 h-5 text-slate-600"></i></button></div></div>
                            <div class="shrink-0 flex flex-col bg-white border border-slate-300 rounded-lg mx-2 mb-2 overflow-hidden shadow-sm"><div class="flex w-full h-10 border-b border-slate-200"><button onclick="quickCheckout('Cash')" class="flex-1 bg-emerald-50 text-emerald-700 text-xs font-bold hover:bg-emerald-100 transition border-l border-slate-200 flex justify-center items-center gap-1" title="اختصار: F8"><i data-lucide="banknote" class="w-3 h-3"></i> نقدي</button><button onclick="quickCheckout('Mada')" class="flex-1 bg-blue-50 text-blue-700 text-xs font-bold hover:bg-blue-100 transition border-l border-slate-200 flex justify-center items-center gap-1" title="اختصار: F9"><i data-lucide="credit-card" class="w-3 h-3"></i> مدى</button><button onclick="quickCheckout('Credit')" class="flex-1 bg-amber-50 text-amber-700 text-xs font-bold hover:bg-amber-100 transition flex justify-center items-center gap-1" title="بيع آجل"><i data-lucide="file-clock" class="w-3 h-3"></i> آجل</button></div><button onclick="processCheckout()" id="checkoutBtn" class="w-full bg-slate-800 hover:bg-slate-900 text-white font-black text-lg h-12 flex justify-center items-center gap-2 transition-colors"><i data-lucide="check-circle" class="w-5 h-5"></i> تأكيد الدفع</button></div>
                        </div>
                    </aside>
                </div>

                <div id="view-purchases" class="app-view hidden w-full h-full bg-slate-50 overflow-y-auto p-6">
                    <div class="max-w-7xl mx-auto space-y-6">
                        <div class="flex justify-between items-end">
                            <div><h2 class="text-3xl font-black text-slate-800">المخزون والمشتريات</h2><p class="text-slate-500">إدارة أوامر الشراء والموردين وتوريد البضاعة</p></div>
                        </div>
                        <div class="grid grid-cols-1 lg:grid-cols-3 gap-6">
                            <div class="lg:col-span-1 bg-white p-5 rounded-2xl shadow-sm border border-slate-200 h-fit">
                                <h3 class="font-bold text-lg text-slate-800 mb-4 border-b border-slate-100 pb-2"><i data-lucide="shopping-cart" class="w-5 h-5 inline text-blue-600"></i> أمر شراء جديد</h3>
                                <form id="poForm" onsubmit="submitPurchaseOrder(event)" class="space-y-4">
                                    <div>
                                        <label class="block text-xs font-bold text-slate-700 mb-1">المورد</label>
                                        <div class="flex gap-2">
                                            <select id="po_supplier" class="flex-1 border border-slate-300 rounded-lg p-2 font-bold text-sm bg-slate-50"></select>
                                            <button type="button" onclick="promptNewSupplier()" class="bg-slate-100 border border-slate-300 rounded-lg px-3 hover:bg-slate-200" title="مورد جديد"><i data-lucide="plus" class="w-4 h-4 text-slate-600"></i></button>
                                        </div>
                                    </div>
                                    <div class="border border-slate-200 rounded-xl p-3 bg-slate-50/50 space-y-3">
                                        <div>
                                            <label class="block text-xs font-bold text-slate-700 mb-1">الصنف</label>
                                            <select id="po_product" class="w-full border border-slate-300 rounded-lg p-2 font-bold text-sm bg-white"></select>
                                        </div>
                                        <div class="grid grid-cols-2 gap-3">
                                            <div><label class="block text-xs font-bold text-slate-700 mb-1">الكمية</label><input type="number" id="po_qty" min="1" step="0.01" class="w-full border border-slate-300 rounded-lg p-2 font-mono text-center"></div>
                                            <div><label class="block text-xs font-bold text-slate-700 mb-1">تكلفة الوحدة</label><input type="number" id="po_cost" min="0" step="0.01" class="w-full border border-slate-300 rounded-lg p-2 font-mono text-center"></div>
                                        </div>
                                        <button type="button" onclick="addPoItem()" class="w-full bg-slate-200 hover:bg-slate-300 text-slate-800 font-bold py-2 rounded-lg transition text-sm flex items-center justify-center gap-1"><i data-lucide="arrow-down" class="w-4 h-4"></i> إضافة للقائمة</button>
                                    </div>
                                    <div class="border border-slate-200 rounded-xl overflow-hidden min-h-[150px] bg-white flex flex-col">
                                        <table class="w-full text-right text-xs">
                                            <thead class="bg-slate-100 border-b border-slate-200"><tr><th class="p-2">الصنف</th><th class="p-2 text-center">كمية</th><th class="p-2 text-center">تكلفة</th><th class="p-2"></th></tr></thead>
                                            <tbody id="poItemsList" class="divide-y divide-slate-100"></tbody>
                                        </table>
                                    </div>
                                    <div class="grid grid-cols-2 gap-3">
                                        <div>
                                            <label class="block text-xs font-bold text-slate-700 mb-1">طريقة دفع المشتريات</label>
                                            <select id="po_payment_method" class="w-full border border-slate-300 rounded-lg p-2 font-bold text-sm bg-slate-50" onchange="togglePoPaymentFields()">
                                                <option value="Cash">كاش</option>
                                                <option value="Mada">مدى / بنك</option>
                                                <option value="Credit">آجل على المورد</option>
                                            </select>
                                        </div>
                                        <div id="po_paid_wrapper">
                                            <label class="block text-xs font-bold text-slate-700 mb-1">المدفوع الآن</label>
                                            <input type="number" id="po_paid_amount" min="0" step="0.01" placeholder="كامل المبلغ" class="w-full border border-slate-300 rounded-lg p-2 font-mono text-center">
                                        </div>
                                    </div>
                                    <div class="flex justify-between items-center bg-blue-50 p-3 rounded-lg border border-blue-100">
                                        <span class="font-bold text-blue-800 text-sm">الإجمالي:</span>
                                        <span id="poTotalDisplay" class="font-black text-blue-700 font-mono text-lg">0.00</span>
                                    </div>
                                    <button type="submit" id="btnSubmitPO" class="w-full bg-blue-600 text-white font-bold py-3 rounded-xl hover:bg-blue-700 transition shadow-md flex justify-center items-center gap-2"><i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد واستلام البضاعة</button>
                                </form>
                            </div>
                            <div class="lg:col-span-2 bg-white rounded-2xl shadow-sm border border-slate-200 overflow-hidden flex flex-col h-full">
                                <div class="p-4 border-b border-slate-100 bg-slate-50 flex justify-between items-center">
                                    <h3 class="font-bold text-slate-800 flex items-center gap-2"><i data-lucide="history" class="w-5 h-5 text-slate-500"></i> سجل المشتريات والتوريد</h3>
                                    <button onclick="fetchPOHistory()" class="text-slate-500 hover:text-slate-800"><i data-lucide="refresh-cw" class="w-4 h-4"></i></button>
                                </div>
                                <div class="flex-1 overflow-y-auto">
                                    <table class="w-full text-right text-sm">
                                        <thead class="bg-slate-100 text-slate-600 border-b border-slate-200"><tr><th class="p-4 font-bold">التاريخ</th><th class="p-4 font-bold">رقم الأمر</th><th class="p-4 font-bold">المورد</th><th class="p-4 font-bold text-center">الدفع</th><th class="p-4 font-bold text-center">المدفوع</th><th class="p-4 font-bold text-center">المتبقي</th><th class="p-4 font-bold text-center">الإجمالي</th></tr></thead>
                                        <tbody id="poHistoryBody" class="divide-y divide-slate-100"></tbody>
                                    </table>
                                </div>
                            </div>
                        </div>
                    
                        <div class="grid grid-cols-1 xl:grid-cols-2 gap-6">
                            <div class="bg-white p-5 rounded-2xl shadow-sm border border-slate-200">
                                <div class="flex justify-between items-start mb-4 border-b border-slate-100 pb-3"><div><h3 class="font-black text-lg text-slate-800 flex items-center gap-2"><i data-lucide="rotate-ccw" class="w-5 h-5 text-orange-600"></i> مرتجع شراء</h3><p class="text-xs text-slate-500 font-bold">ابحث برقم أمر الشراء ثم حدد الكميات المرتجعة للمورد</p></div></div>
                                <div class="flex gap-2 mb-4"><input id="purchaseReturnSearchInput" type="number" placeholder="رقم أمر الشراء مثل 5001" class="flex-1 border border-slate-300 rounded-xl p-3 font-mono text-center font-black"><button onclick="searchPurchaseForReturn()" class="bg-orange-600 text-white px-5 rounded-xl font-bold hover:bg-orange-700 flex items-center gap-2"><i data-lucide="search" class="w-4 h-4"></i> بحث</button></div>
                                <div id="purchaseReturnInfo" class="hidden bg-orange-50 border border-orange-100 rounded-xl p-3 text-sm mb-4"></div>
                                <div class="border border-slate-200 rounded-xl overflow-hidden"><table class="w-full text-right text-xs"><thead class="bg-slate-100 text-slate-600"><tr><th class="p-2">الصنف</th><th class="p-2 text-center">المشترى</th><th class="p-2 text-center">مرتجع سابق</th><th class="p-2 text-center">المتبقي</th><th class="p-2 text-center">المخزون</th><th class="p-2 text-center">التكلفة</th><th class="p-2 text-center">كمية الإرجاع</th></tr></thead><tbody id="purchaseReturnItemsBody"><tr><td colspan="7" class="p-6 text-center text-slate-400">ابحث عن أمر شراء لعرض الأصناف</td></tr></tbody></table></div>
                                <div class="mt-4 flex gap-2"><input id="purchaseReturnNotes" placeholder="ملاحظات المرتجع (اختياري)" class="flex-1 border border-slate-300 rounded-xl p-3 text-sm"><button onclick="executePurchaseReturn()" class="bg-slate-800 text-white px-6 rounded-xl font-bold hover:bg-slate-900 flex items-center gap-2"><i data-lucide="check-circle" class="w-4 h-4"></i> تنفيذ المرتجع</button></div>
                            </div>
                            <div class="bg-white rounded-2xl shadow-sm border border-slate-200 overflow-hidden"><div class="p-4 border-b border-slate-100 bg-slate-50 flex justify-between items-center"><h3 class="font-black text-slate-800 flex items-center gap-2"><i data-lucide="clipboard-list" class="w-5 h-5 text-orange-600"></i> سجل مرتجعات الشراء</h3><button onclick="fetchPurchaseReturnHistory()" class="text-slate-500 hover:text-slate-800"><i data-lucide="refresh-cw" class="w-4 h-4"></i></button></div><div class="overflow-y-auto max-h-[390px]"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-600"><tr><th class="p-3">رقم المرتجع</th><th class="p-3">أمر الشراء</th><th class="p-3">المورد</th><th class="p-3 text-center">الكمية</th><th class="p-3 text-center">الإجمالي</th></tr></thead><tbody id="purchaseReturnHistoryBody"><tr><td colspan="5" class="p-6 text-center text-slate-400">لا توجد بيانات</td></tr></tbody></table></div></div>
                        </div>
                    </div>
                </div>

                <div id="view-products" class="app-view hidden w-full h-full bg-slate-50 overflow-y-auto p-6">
                    <div class="max-w-7xl mx-auto space-y-6">
                        <div class="flex justify-between items-end"><div><h2 class="text-3xl font-black text-slate-800">إدارة البضاعة والأصناف</h2><p class="text-slate-500">إظهار/إخفاء الأصناف، إدارة الأقسام، تعديل الأسعار، ومراقبة هوامش الربح</p></div><div class="flex gap-3 items-center"><select id="managerProductStatus" onchange="fetchManagerProducts()" class="border border-slate-300 rounded-lg py-2.5 px-3 text-sm font-bold bg-white shadow-sm"><option value="active">الأصناف الظاهرة</option><option value="hidden">الأصناف المخفية</option><option value="all">كل الأصناف</option></select><div class="relative w-80"><i data-lucide="search" class="w-4 h-4 absolute right-3 top-3.5 text-slate-400"></i><input type="text" id="managerProductSearch" onkeyup="handleManagerProductSearch(event)" placeholder="بحث باسم الصنف أو الباركود..." class="w-full border border-slate-300 rounded-lg py-2.5 pr-9 pl-3 text-sm focus:outline-none focus:border-teal-500 font-bold shadow-sm"></div><button onclick="openCategoryManagerModal()" class="bg-white border border-slate-300 text-slate-700 px-5 py-2.5 rounded-lg shadow-sm hover:bg-slate-50 transition flex items-center gap-2 font-bold"><i data-lucide="folder-tree" class="w-4 h-4"></i> الأقسام</button><button onclick="openAddProductModal()" class="bg-slate-800 text-white px-5 py-2.5 rounded-lg shadow-md hover:bg-slate-900 transition flex items-center gap-2 font-bold"><i data-lucide="plus" class="w-4 h-4"></i> صنف جديد</button></div></div>
                        <div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-600 border-b border-slate-200"><tr><th class="p-4 font-bold">الاسم</th><th class="p-4 font-bold">الحالة</th><th class="p-4 font-bold">القسم</th><th class="p-4 font-bold text-center">السعر</th><th class="p-4 font-bold text-center">التكلفة</th><th class="p-4 font-bold text-center">الربح (%)</th><th class="p-4 font-bold text-center">المخزون</th><th class="p-4 font-bold text-center">إجراءات</th></tr></thead><tbody id="managerProductsBody" class="divide-y divide-slate-100"></tbody></table></div>
                    </div>
                </div>

                <div id="view-finance" class="app-view hidden w-full h-full bg-slate-50 flex flex-col">
                    <div class="bg-white border-b border-slate-200 px-6 pt-6 shrink-0"><div class="max-w-6xl mx-auto"><h2 class="text-3xl font-black text-slate-800 mb-1 flex items-center gap-2"><i data-lucide="wallet" class="w-8 h-8 text-amber-500"></i> المالية والتقارير</h2><p class="text-slate-500 mb-6">التقارير الشاملة، المصروفات العامة، والموارد البشرية</p><div class="flex gap-6"><button onclick="switchFinanceTab('tab-reports')" id="btn-tab-reports" class="finance-tab active pb-3 font-bold text-slate-600">مركز التقارير (A4)</button><button onclick="switchFinanceTab('tab-expenses')" id="btn-tab-expenses" class="finance-tab pb-3 font-bold text-slate-600">المصروفات التشغيلية</button><button onclick="switchFinanceTab('tab-employees')" id="btn-tab-employees" class="finance-tab pb-3 font-bold text-slate-600">الموظفين</button><button onclick="switchFinanceTab('tab-advances')" id="btn-tab-advances" class="finance-tab pb-3 font-bold text-slate-600">السحبيات</button><button onclick="switchFinanceTab('tab-salaries')" id="btn-tab-salaries" class="finance-tab pb-3 font-bold text-slate-600">الرواتب</button></div></div></div>
                    <div class="flex-1 overflow-y-auto p-6"><div class="max-w-6xl mx-auto h-full relative">
                        
                        <div id="tab-reports" class="finance-content block space-y-6">
                            <div class="bg-white p-6 rounded-2xl shadow-sm border border-slate-200">
                                <h3 class="font-bold text-lg mb-4 text-slate-800 border-b border-slate-100 pb-2">خيارات استخراج التقرير</h3>
                                <div class="grid grid-cols-1 md:grid-cols-5 gap-4 items-end">
                                    <div><label class="block text-xs font-bold text-slate-700 mb-1">نوع التقرير</label>
                                        <select id="reportType" class="w-full border border-slate-300 rounded-lg p-2.5 font-bold">
                                            <option value="dashboard">لوحة القيادة (ملخص الأداء)</option>
                                            <option value="invoices_history">سجل الفواتير التفصيلي</option>
                                            <option value="sales">تقرير المبيعات الشامل</option>
                                            <option value="purchases">تقرير المشتريات (الموردين)</option>
                                            <option value="purchase_returns">تقرير مرتجعات الشراء</option>
                                            <option value="inventory">تقرير جرد وتقييم المخزون</option>
                                            <option value="pnl">قائمة الدخل والأرباح والخسائر (P&L)</option>
                                            <option value="expenses">تقرير المصروفات التشغيلية</option>
                                            <option value="hr">تقرير رواتب الموظفين والسحبيات</option>
                                            <option value="returns">تقرير المرتجعات وإشعارات الدائن</option>
                                            <option value="credit_sales">تقرير المبيعات الآجلة وأعمار الديون</option>
                                            <option value="customers">تقرير العملاء</option>
                                            <option value="suppliers">تقرير الموردين</option>
                                            <option value="supplier_accounts">حسابات الموردين والشراء الآجل</option>
                                            <option value="employees">تقرير الموظفين</option>
                                            <option value="damages">تقرير التوالف وخسائر المخزون</option>
                                        </select>
                                    </div>
                                    <div><label class="block text-xs font-bold text-slate-700 mb-1">من تاريخ</label><input type="date" id="reportStartDate" class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-sm"></div>
                                    <div><label class="block text-xs font-bold text-slate-700 mb-1">إلى تاريخ</label><input type="date" id="reportEndDate" class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-sm"></div>
                                    <div><label class="block text-xs font-bold text-slate-700 mb-1">بحث بالاسم</label><input id="reportNameFilter" placeholder="عميل / مورد / موظف" class="w-full border border-slate-300 rounded-lg p-2.5 font-bold text-sm"></div>
                                    <div class="flex gap-2"><button onclick="generateReport()" class="flex-1 bg-slate-800 text-white font-bold py-2.5 rounded-lg hover:bg-slate-900 transition">عرض</button><button onclick="printA4('reportA4Container')" class="bg-blue-600 text-white px-4 py-2.5 rounded-lg hover:bg-blue-700 transition" title="طباعة A4"><i data-lucide="printer" class="w-5 h-5"></i></button></div>
                                </div>
                            </div>
                            <div class="bg-white rounded-2xl shadow-sm border border-slate-200 p-8 min-h-[500px] flex flex-col text-slate-400" id="reportPreviewArea">
                                <div class="m-auto text-center"><i data-lucide="file-bar-chart" class="w-16 h-16 mx-auto mb-3 opacity-30"></i><p class="font-bold">يرجى تحديد الخيارات والضغط على "عرض"</p></div>
                            </div>
                        </div>

                        <div id="tab-expenses" class="finance-content hidden space-y-6"><div class="flex justify-between items-end"><h3 class="text-xl font-bold text-slate-800">سجل المصروفات التشغيلية</h3><button onclick="document.getElementById('addGeneralExpenseFormContainer').classList.toggle('hidden')" class="bg-amber-500 text-white px-4 py-2 rounded-lg shadow-md hover:bg-amber-600 transition flex items-center gap-2 font-bold"><i data-lucide="plus" class="w-4 h-4"></i> مصروف جديد</button></div><div id="addGeneralExpenseFormContainer" class="bg-white p-6 rounded-2xl shadow-md border border-amber-100 hidden relative"><div class="absolute top-0 left-0 w-1 h-full bg-amber-500"></div><form onsubmit="submitGeneralExpense(event)" class="grid grid-cols-1 md:grid-cols-4 gap-4 items-end"><div><label class="block text-xs font-bold text-slate-700 mb-1">القسم</label><select id="fin_exp_cat" class="w-full border border-slate-300 rounded-lg p-2.5 font-bold"><option>إيجار</option><option>فواتير خدمات</option><option>تسويق</option><option>صيانة</option><option>أخرى</option></select></div><div><label class="block text-xs font-bold text-slate-700 mb-1">المبلغ</label><input type="number" step="0.01" id="fin_exp_amt" required class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-center"></div><div><label class="block text-xs font-bold text-slate-700 mb-1">البيان</label><input type="text" id="fin_exp_notes" required class="w-full border border-slate-300 rounded-lg p-2.5"></div><div><button type="submit" class="w-full bg-amber-600 text-white font-bold py-2.5 rounded-lg hover:bg-amber-700 transition">حفظ المصروف</button></div></form></div><div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">التاريخ</th><th class="p-4 font-bold">التصنيف</th><th class="p-4 font-bold">المبلغ</th><th class="p-4 font-bold">البيان</th></tr></thead><tbody id="generalExpensesTableBody" class="divide-y divide-slate-100"></tbody></table></div></div>
                        <div id="tab-employees" class="finance-content hidden space-y-6"><div class="flex justify-between items-end"><h3 class="text-xl font-bold text-slate-800">قائمة الموظفين</h3><button onclick="document.getElementById('addEmployeeFormContainer').classList.toggle('hidden')" class="bg-teal-600 text-white px-4 py-2 rounded-lg shadow-md hover:bg-teal-700 transition flex items-center gap-2 font-bold"><i data-lucide="user-plus" class="w-4 h-4"></i> تعيين موظف</button></div><div id="addEmployeeFormContainer" class="bg-white p-6 rounded-2xl shadow-md border border-teal-100 hidden relative"><div class="absolute top-0 left-0 w-1 h-full bg-teal-500"></div><form onsubmit="submitEmployee(event)" class="grid grid-cols-1 md:grid-cols-4 gap-4 items-end"><div><label class="block text-xs font-bold text-slate-700 mb-1">الاسم الكامل</label><input type="text" id="fin_emp_name" required class="w-full border border-slate-300 rounded-lg p-2.5"></div><div><label class="block text-xs font-bold text-slate-700 mb-1">رقم الجوال</label><input type="text" id="fin_emp_phone" class="w-full border border-slate-300 rounded-lg p-2.5 font-mono"></div><div><label class="block text-xs font-bold text-slate-700 mb-1">الراتب الأساسي</label><input type="number" step="0.01" id="fin_emp_salary" required class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-center"></div><div><button type="submit" class="w-full bg-teal-600 text-white font-bold py-2.5 rounded-lg hover:bg-teal-700 transition">حفظ الموظف</button></div></form></div><div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">الموظف</th><th class="p-4 font-bold">الجوال</th><th class="p-4 font-bold">التعيين</th><th class="p-4 font-bold">الراتب</th><th class="p-4 font-bold text-center">الحالة</th></tr></thead><tbody id="employeesTableBody" class="divide-y divide-slate-100"></tbody></table></div></div>
                        <div id="tab-advances" class="finance-content hidden space-y-6"><div class="flex justify-between items-end"><h3 class="text-xl font-bold text-slate-800">سحبيات الموظفين</h3><button onclick="document.getElementById('addAdvanceFormContainer').classList.toggle('hidden')" class="bg-rose-600 text-white px-4 py-2 rounded-lg shadow-md hover:bg-rose-700 transition flex items-center gap-2 font-bold"><i data-lucide="hand-coins" class="w-4 h-4"></i> تسجيل سحبية</button></div><div id="addAdvanceFormContainer" class="bg-white p-6 rounded-2xl shadow-md border border-rose-100 hidden relative"><div class="absolute top-0 left-0 w-1 h-full bg-rose-500"></div><form onsubmit="submitAdvance(event)" class="grid grid-cols-1 md:grid-cols-4 gap-4 items-end"><div><label class="block text-xs font-bold text-slate-700 mb-1">الموظف</label><select id="fin_adv_emp" required class="w-full border border-slate-300 rounded-lg p-2.5 font-bold emp-select-dropdown"></select></div><div><label class="block text-xs font-bold text-slate-700 mb-1">مبلغ السحبية</label><input type="number" step="0.01" id="fin_adv_amt" required class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-center"></div><div><label class="block text-xs font-bold text-slate-700 mb-1">البيان</label><input type="text" id="fin_adv_notes" class="w-full border border-slate-300 rounded-lg p-2.5"></div><div><button type="submit" class="w-full bg-rose-600 text-white font-bold py-2.5 rounded-lg hover:bg-rose-700 transition">حفظ السحبية</button></div></form></div><div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">التاريخ</th><th class="p-4 font-bold">الموظف</th><th class="p-4 font-bold">المبلغ</th><th class="p-4 font-bold">البيان</th><th class="p-4 font-bold text-center">الحالة</th></tr></thead><tbody id="advancesTableBody" class="divide-y divide-slate-100"></tbody></table></div></div>
                        <div id="tab-salaries" class="finance-content hidden space-y-6"><div class="flex justify-between items-end"><h3 class="text-xl font-bold text-slate-800">صرف الرواتب</h3><button onclick="document.getElementById('processSalaryFormContainer').classList.toggle('hidden')" class="bg-indigo-600 text-white px-4 py-2 rounded-lg shadow-md hover:bg-indigo-700 transition flex items-center gap-2 font-bold"><i data-lucide="calculator" class="w-4 h-4"></i> تجهيز راتب</button></div><div id="processSalaryFormContainer" class="bg-white p-6 rounded-2xl shadow-md border border-indigo-100 hidden relative"><div class="absolute top-0 left-0 w-1 h-full bg-indigo-500"></div><form onsubmit="submitProcessSalary(event)" class="grid grid-cols-1 md:grid-cols-3 gap-4 items-end"><div><label class="block text-xs font-bold text-slate-700 mb-1">الموظف</label><select id="fin_sal_emp" required class="w-full border border-slate-300 rounded-lg p-2.5 font-bold emp-select-dropdown"></select></div><div><label class="block text-xs font-bold text-slate-700 mb-1">شهر الاستحقاق</label><input type="month" id="fin_sal_month" required class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-center" dir="ltr"></div><div><button type="submit" class="w-full bg-indigo-600 text-white font-bold py-2.5 rounded-lg hover:bg-indigo-700 transition"><i data-lucide="check-circle" class="w-4 h-4 inline"></i> صرف الراتب</button></div></form></div><div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">تاريخ الصرف</th><th class="p-4 font-bold">الموظف</th><th class="p-4 font-bold">عن شهر</th><th class="p-4 font-bold text-center">الراتب الأساسي</th><th class="p-4 font-bold text-center text-rose-600">خصميات</th><th class="p-4 font-bold text-center text-emerald-600">الصافي المدفوع</th></tr></thead><tbody id="salariesTableBody" class="divide-y divide-slate-100"></tbody></table></div></div>
                    </div></div>
                </div>

                <div id="view-quotations" class="app-view hidden w-full h-full bg-slate-50 overflow-y-auto p-6"><div class="max-w-5xl mx-auto space-y-6"><div class="flex justify-between items-end"><div><h2 class="text-3xl font-black text-slate-800">عروض الأسعار المحفوظة</h2><p class="text-slate-500">حفظ واسترجاع وطباعة عروض الأسعار للعملاء (A4)</p></div><button onclick="fetchQuotations()" class="bg-white border border-slate-300 text-slate-700 px-4 py-2 rounded-lg shadow-sm hover:bg-slate-50 transition flex items-center gap-2 font-bold"><i data-lucide="refresh-cw" class="w-4 h-4"></i> تحديث</button></div><div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden"><table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">رقم العرض</th><th class="p-4 font-bold">التاريخ</th><th class="p-4 font-bold">العميل</th><th class="p-4 font-bold text-center">الإجمالي</th><th class="p-4 font-bold text-center">إجراءات</th></tr></thead><tbody id="quotationsTableBody" class="divide-y divide-slate-100"></tbody></table></div></div></div>



                <div id="view-users" class="app-view hidden w-full h-full bg-slate-50 overflow-y-auto p-6">
                    <div class="max-w-5xl mx-auto space-y-6">
                        <div class="flex justify-between items-end">
                            <div><h2 class="text-3xl font-black text-slate-800">صلاحيات النظام</h2><p class="text-slate-500">إدارة المستخدمين وأرقام الدخول.</p></div>
                            <button type="button" onclick="document.getElementById('addUserFormContainer').classList.toggle('hidden')" class="bg-slate-800 text-white px-4 py-2 rounded-lg shadow-md hover:bg-slate-900 transition flex items-center gap-2 font-bold"><i data-lucide="user-plus" class="w-4 h-4"></i> مستخدم جديد</button>
                        </div>
                        <div id="addUserFormContainer" class="bg-white p-6 rounded-2xl shadow-md border border-slate-200 hidden">
                            <form onsubmit="saveUser(event)" class="grid grid-cols-1 md:grid-cols-4 gap-4 items-end">
                                <div><label class="block text-xs font-bold text-slate-700 mb-1">اسم المستخدم</label><input id="usr_name" required class="w-full border border-slate-300 rounded-lg p-2.5 font-bold"></div>
                                <div><label class="block text-xs font-bold text-slate-700 mb-1">رمز الدخول PIN</label><input id="usr_pin" required minlength="4" maxlength="8" inputmode="numeric" class="w-full border border-slate-300 rounded-lg p-2.5 font-mono text-center" dir="ltr"></div>
                                <div><label class="block text-xs font-bold text-slate-700 mb-1">الدور</label><select id="usr_role" class="w-full border border-slate-300 rounded-lg p-2.5 font-bold bg-white"><option value="Admin">مدير</option><option value="Cashier">كاشير</option></select></div>
                                <div><button type="submit" class="w-full bg-teal-600 text-white font-bold py-2.5 rounded-lg hover:bg-teal-700 transition"><i data-lucide="save" class="w-4 h-4 inline"></i> حفظ</button></div>
                            </form>
                        </div>
                        <div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden">
                            <table class="w-full text-right text-sm"><thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-4 font-bold">الاسم</th><th class="p-4 font-bold">الدور</th><th class="p-4 font-bold text-center">إجراءات</th></tr></thead><tbody id="usersTableBody" class="divide-y divide-slate-100"></tbody></table>
                        </div>
                    </div>
                </div>

                <div id="view-settings" class="app-view hidden w-full h-full bg-slate-50 overflow-y-auto p-6"><div class="max-w-3xl mx-auto space-y-6"><div><h2 class="text-3xl font-black text-slate-800">الإعدادات</h2><p class="text-slate-500">تهيئة النظام وتنسيق الإيصال.</p></div><div class="bg-white p-8 rounded-2xl shadow-sm border border-slate-200"><form id="settingsForm" onsubmit="saveSettings(event)" class="space-y-6"><div><label class="block text-sm font-bold text-slate-700 mb-2">اسم الشركة</label><input type="text" id="set_company" required class="w-full border border-slate-300 rounded-lg p-3 font-bold text-lg"></div><div class="grid grid-cols-2 gap-4"><div><label class="block text-sm font-bold text-slate-700 mb-2">رسالة الترحيب</label><input type="text" id="set_header" class="w-full border border-slate-300 rounded-lg p-3 text-sm"></div><div><label class="block text-sm font-bold text-slate-700 mb-2">رسالة التوديع</label><input type="text" id="set_footer" class="w-full border border-slate-300 rounded-lg p-3 text-sm"></div></div><div class="flex items-center gap-2 mt-4 bg-orange-50 p-4 rounded-lg border border-orange-200"><input type="checkbox" id="set_neg_stock" class="w-5 h-5 text-orange-600 rounded border-slate-300 cursor-pointer"><label for="set_neg_stock" class="text-sm font-bold text-orange-800 cursor-pointer">السماح بالبيع بالسالب (تجاوز المخزون)</label></div><div class="pt-4 border-t border-slate-100"><button type="submit" class="bg-slate-800 hover:bg-slate-900 text-white font-bold py-3 px-8 rounded-lg shadow-md transition flex items-center gap-2 text-lg"><i data-lucide="save" class="w-5 h-5"></i> حفظ الإعدادات</button></div></form></div></div></div>



        <!-- Checkout Confirm Modal - required for POS payment confirmation -->
        <div id="checkoutConfirmModal" class="fixed inset-0 z-[450] bg-slate-900/80 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div id="checkoutConfirmContent" class="bg-white w-full max-w-md rounded-2xl shadow-2xl overflow-hidden transform scale-95 transition-transform duration-200">
                <div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center">
                    <h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="shield-check" class="w-6 h-6 text-teal-600"></i> تأكيد الدفع</h2>
                    <button type="button" onclick="closeCheckoutConfirm()" class="text-slate-400 hover:text-red-500 bg-white rounded-full p-1 transition"><i data-lucide="x" class="w-5 h-5"></i></button>
                </div>
                <div class="p-6 space-y-5">
                    <div class="bg-teal-50 border border-teal-100 rounded-2xl p-5 text-center">
                        <span class="block text-xs font-bold text-teal-700 mb-2">المبلغ المطلوب</span>
                        <div class="text-4xl font-black text-teal-700 font-mono"><span id="confirmAmount">0.00</span> <span class="text-sm">SAR</span></div>
                    </div>
                    <div class="grid grid-cols-3 gap-2">
                        <button type="button" onclick="setConfirmPaymentMethod('Cash')" class="confirm-method-btn bg-emerald-50 text-emerald-700 border border-emerald-100 rounded-xl py-3 font-black hover:bg-emerald-100"><i data-lucide="banknote" class="w-4 h-4 inline"></i> نقدي</button>
                        <button type="button" onclick="setConfirmPaymentMethod('Mada')" class="confirm-method-btn bg-blue-50 text-blue-700 border border-blue-100 rounded-xl py-3 font-black hover:bg-blue-100"><i data-lucide="credit-card" class="w-4 h-4 inline"></i> مدى</button>
                        <button type="button" onclick="setConfirmPaymentMethod('Credit')" class="confirm-method-btn bg-amber-50 text-amber-700 border border-amber-100 rounded-xl py-3 font-black hover:bg-amber-100"><i data-lucide="file-clock" class="w-4 h-4 inline"></i> آجل</button>
                    </div>
                    <div class="flex justify-between items-center bg-slate-50 border border-slate-200 rounded-xl p-4 text-sm">
                        <span class="text-slate-500 font-bold">طريقة الدفع المختارة</span>
                        <span id="confirmPaymentMethodBadge" class="bg-slate-800 text-white px-3 py-1.5 rounded-lg font-black">نقدي</span>
                    </div>
                    <div class="text-xs text-slate-500 leading-6 bg-slate-50 rounded-xl p-3 border border-slate-100">
                        تأكد من المبلغ وطريقة الدفع قبل الاعتماد. في البيع الآجل يجب اختيار عميل أولاً.
                    </div>
                    <div class="flex gap-3 pt-2">
                        <button type="button" id="executeConfirmBtn" onclick="executeCheckout()" class="flex-[2] bg-teal-600 hover:bg-teal-700 text-white font-black py-3.5 rounded-xl transition shadow-md flex justify-center items-center gap-2"><i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد الدفع</button>
                        <button type="button" onclick="closeCheckoutConfirm()" class="flex-1 bg-white border border-slate-300 text-slate-700 font-bold py-3.5 rounded-xl hover:bg-slate-50">إلغاء</button>
                    </div>
                </div>
            </div>
        </div>

        <div id="receiptModal" class="fixed inset-0 z-[400] bg-slate-900/80 backdrop-blur-sm hidden flex items-center justify-center p-4"><div class="flex flex-col items-center transform transition-transform scale-95 duration-200 bg-white p-6 rounded-2xl shadow-2xl max-h-[95vh] w-[380px]" id="receiptContent"><div class="flex justify-between w-full mb-4 items-center shrink-0"><h3 class="font-bold text-lg text-slate-800" id="rTitle">الإيصال</h3><button onclick="closeReceipt()" class="text-slate-400 hover:text-red-500 bg-slate-100 rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div><div class="w-full overflow-y-auto hide-scrollbar flex-1 border border-slate-200 p-4 bg-white shadow-inner relative rounded-lg"><div id="thermalReceiptContainer" class="thermal-receipt text-[11px] font-mono text-black w-full" style="box-shadow: none; border: none; padding: 0;"><div class="text-center mb-3"><h2 class="text-lg font-bold mb-1" id="rCompany">بوتيك الورد</h2><p class="text-[10px] mb-1 whitespace-pre-wrap" id="rHeader"></p></div><div class="thermal-dashed border-b border-dashed border-black my-2"></div><div class="text-[10px] space-y-1 mb-2"><div class="flex justify-between"><span>رقم الفاتورة:</span><span id="rUUID" class="font-bold"></span></div><div class="flex justify-between"><span>التاريخ:</span><span id="rDate"></span></div><div class="flex justify-between"><span>الكاشير:</span><span id="rCashier" class="font-bold"></span></div></div><div class="thermal-dashed border-b border-dashed border-black my-2"></div><table class="w-full text-right text-[10px] my-2"><thead><tr class="border-b border-black"><th class="pb-1 w-1/2">الصنف</th><th class="pb-1 text-center">الكم</th><th class="pb-1">سعر</th><th class="pb-1">مجموع</th></tr></thead><tbody id="rItems"></tbody></table><div class="thermal-dashed border-b border-dashed border-black my-2"></div><div class="space-y-1 text-[10px] mb-2"><div class="flex justify-between" id="rSubTot"></div></div><div class="flex justify-between text-sm font-extrabold my-2 border-t border-black pt-2"><span>الإجمالي:</span><span id="rTot"></span></div><p class="text-center text-[9px] mt-2 font-bold whitespace-pre-wrap" id="rFooter">شكراً لزيارتكم</p></div></div><div class="mt-5 flex flex-wrap gap-2 w-full shrink-0"><button onclick="printInvoiceA4()" class="flex-1 min-w-[140px] bg-blue-600 hover:bg-blue-700 text-white py-3 rounded-xl text-sm font-bold transition flex justify-center gap-2 items-center shadow-md"><i data-lucide="file-text" class="w-4 h-4"></i> طباعة A4</button><button onclick="printThermal()" class="flex-1 min-w-[140px] bg-slate-800 hover:bg-slate-900 text-white py-3 rounded-xl text-sm font-bold transition flex justify-center gap-2 items-center shadow-md"><i data-lucide="printer" class="w-4 h-4"></i> إيصال حراري</button><button onclick="closeReceipt()" class="w-full bg-slate-100 text-slate-700 py-3 rounded-xl text-sm font-bold hover:bg-slate-200 transition border border-slate-200 mt-1">إغلاق النافذة</button></div></div></div>
        
        <!-- Print Containers (Hidden on Screen, Visible on Print) -->
        <div id="reportA4Container" class="hidden"></div>
        <div id="quotationA4Container" class="hidden"></div>
        <div id="invoiceA4Container" class="hidden"></div>

        <div id="returnModal" class="fixed inset-0 z-[250] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div class="bg-white w-full max-w-4xl rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200 h-[85vh]" id="returnContent">
                <div class="bg-rose-50 border-b border-rose-100 p-5 flex justify-between items-center">
                    <h2 class="text-xl font-black text-rose-800 flex items-center gap-2"><i data-lucide="undo-2" class="w-6 h-6"></i> المرتجعات وإشعار الدائن</h2>
                    <div class="flex gap-2 items-center"><button onclick="openReturnHistoryModal()" class="bg-white border border-rose-200 text-rose-700 px-3 py-1.5 rounded-lg font-bold text-sm hover:bg-rose-50 flex items-center gap-1"><i data-lucide="history" class="w-4 h-4"></i> سجل المرتجعات</button><button onclick="closeReturnModal()" class="text-rose-400 hover:text-red-500 transition bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                </div>
                <div class="p-5 flex flex-row-reverse gap-3 border-b border-slate-200 bg-white shrink-0">
                    <button onclick="searchInvoiceForReturn()" class="bg-slate-800 text-white px-8 py-3 rounded-xl font-bold hover:bg-slate-900 transition flex items-center gap-2"><i data-lucide="search" class="w-5 h-5"></i> جلب الفاتورة</button>
                    <input type="number" id="returnSearchBox" dir="ltr" placeholder="...أدخل رقم الفاتورة (أرقام فقط)" class="flex-1 border border-slate-300 rounded-xl p-3 focus:border-rose-500 font-mono text-lg font-bold text-left bg-slate-50 focus:bg-white">
                </div>
                <div class="flex-1 overflow-y-auto bg-slate-50 p-5">
                    <div id="returnInvoiceDetails" class="hidden flex flex-col h-full">
                        <div class="bg-white p-5 rounded-xl border border-slate-200 mb-5 shadow-sm">
                            <div class="grid grid-cols-2 md:grid-cols-4 gap-4 text-sm">
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">رقم الفاتورة</span><span id="retInvUUID" class="font-black font-mono text-slate-800"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">التاريخ</span><span id="retInvDate" class="font-bold text-slate-800"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">العميل</span><span id="retInvCustomer" class="font-bold text-slate-800"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">الكاشير</span><span id="retInvCashier" class="font-bold text-slate-800"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">طريقة الدفع</span><span id="retInvMethod" class="font-bold text-slate-800"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">الإجمالي</span><span id="retInvTotal" class="font-black text-teal-600 font-mono"></span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">الخصم</span><span id="retInvDiscount" class="font-bold text-orange-600 font-mono">0.00</span></div>
                                <div><span class="text-slate-500 block mb-1 text-xs font-bold">صافي الفاتورة</span><span id="retInvNet" class="font-black text-slate-800 font-mono"></span></div>
                            </div>
                        </div>
                        <h3 class="font-black text-slate-800 mb-3 text-lg">الأصناف المتاحة للإرجاع</h3>
                        <div class="bg-white border border-slate-200 rounded-xl overflow-hidden flex-1 shadow-sm">
                            <table class="w-full text-right text-sm">
                                <thead class="bg-slate-100 text-slate-600 border-b border-slate-200"><tr><th class="p-4 font-bold">الصنف</th><th class="p-4 font-bold text-center">المباعة</th><th class="p-4 font-bold text-center">مرتجع سابق</th><th class="p-4 font-bold text-center">المتبقي</th><th class="p-4 font-bold text-center">السعر</th><th class="p-4 font-bold text-center">قيمة السطر</th><th class="p-4 w-40 text-center font-bold">المرتجع الآن</th></tr></thead>
                                <tbody id="returnItemsBody" class="divide-y divide-slate-100"></tbody>
                            </table>
                        </div>
                    </div>
                    <div id="returnEmptyState" class="h-full flex flex-col items-center justify-center text-slate-400"><div class="w-24 h-24 bg-slate-100 rounded-full flex items-center justify-center mb-4"><i data-lucide="receipt" class="w-10 h-10 opacity-40"></i></div><p class="font-bold text-lg text-slate-500">ابحث برقم الفاتورة للبدء</p></div>
                </div>
                <div class="p-5 border-t border-slate-200 bg-white shrink-0 flex justify-between items-center">
                    <div class="text-sm font-bold text-slate-600">المبلغ المرتجع: <span id="returnCalcTotal" class="text-3xl text-rose-600 font-black ml-2 font-mono">0.00</span></div>
                    <button onclick="executeReturn()" id="executeReturnBtn" class="bg-rose-600 hover:bg-rose-700 text-white font-bold py-3.5 px-10 rounded-xl transition flex items-center gap-2 opacity-50 cursor-not-allowed" disabled><i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد الإرجاع</button>
                </div>
            </div>
        </div>

        <div id="returnHistoryModal" class="fixed inset-0 z-[260] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div class="bg-white w-full max-w-6xl rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200 h-[85vh]" id="returnHistoryContent">
                <div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center shrink-0"><h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="history" class="w-6 h-6 text-rose-600"></i> سجل المرتجعات</h2><button onclick="closeReturnHistoryModal()" class="text-slate-400 hover:text-red-500 transition bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                <div class="p-4 border-b border-slate-200 bg-white grid grid-cols-1 md:grid-cols-5 gap-3 shrink-0">
                    <input id="returnHistorySearch" type="text" placeholder="بحث برقم المرتجع أو الفاتورة" class="md:col-span-2 border border-slate-300 rounded-lg p-2.5 font-bold" onkeyup="if(event.key==='Enter') fetchReturnHistory()">
                    <input id="returnHistoryStart" type="date" class="border border-slate-300 rounded-lg p-2.5 font-mono">
                    <input id="returnHistoryEnd" type="date" class="border border-slate-300 rounded-lg p-2.5 font-mono">
                    <button onclick="fetchReturnHistory()" class="bg-slate-800 text-white rounded-lg font-bold hover:bg-slate-900 flex justify-center items-center gap-2"><i data-lucide="search" class="w-4 h-4"></i> عرض</button>
                </div>
                <div class="flex-1 overflow-auto bg-slate-50 p-4">
                    <table class="w-full text-right text-sm bg-white border border-slate-200 rounded-xl overflow-hidden shadow-sm">
                        <thead class="bg-slate-100 text-slate-700 border-b border-slate-200"><tr><th class="p-3">رقم المرتجع</th><th class="p-3">رقم الفاتورة</th><th class="p-3">التاريخ</th><th class="p-3 text-center">عدد الأصناف</th><th class="p-3 text-center">إجمالي الكمية</th><th class="p-3 text-center">المبلغ</th><th class="p-3">العميل</th><th class="p-3">الكاشير</th><th class="p-3">الدفع</th><th class="p-3 text-center">طباعة</th></tr></thead>
                        <tbody id="returnHistoryBody" class="divide-y divide-slate-100"></tbody>
                    </table>
                </div>
            </div>
        </div>

        <div id="categoryManagerModal" class="fixed inset-0 z-[300] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div class="bg-white w-full max-w-4xl rounded-2xl shadow-2xl overflow-hidden transform scale-95 transition-transform duration-200" id="categoryManagerContent">
                <div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center"><h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="folder-tree" class="w-6 h-6 text-teal-600"></i> إدارة الأقسام والتصنيفات</h2><button onclick="closeCategoryManagerModal()" class="text-slate-400 hover:text-red-500 bg-white rounded-full p-1 transition"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                <div class="p-6 grid grid-cols-1 lg:grid-cols-3 gap-6">
                    <form id="categoryForm" onsubmit="submitCategoryForm(event)" class="bg-slate-50 border border-slate-200 rounded-xl p-4 h-fit space-y-3">
                        <input type="hidden" id="cat_id" value="">
                        <h3 class="font-black text-slate-800 mb-2">بيانات القسم</h3>
                        <div><label class="block text-xs font-bold text-slate-600 mb-1">اسم القسم *</label><input id="cat_name" required class="w-full border border-slate-300 rounded-lg p-2.5 bg-white font-bold"></div>
                        <div><label class="block text-xs font-bold text-slate-600 mb-1">ترتيب العرض</label><input id="cat_sort" type="number" value="0" class="w-full border border-slate-300 rounded-lg p-2.5 bg-white font-mono" dir="ltr"></div>
                        <div><label class="block text-xs font-bold text-slate-600 mb-1">ملاحظات</label><input id="cat_desc" class="w-full border border-slate-300 rounded-lg p-2.5 bg-white"></div>
                        <label class="flex items-center gap-2 text-sm font-bold text-slate-700 bg-white border border-slate-200 rounded-lg p-3"><input type="checkbox" id="cat_active" checked class="w-5 h-5"> ظاهر في نقطة البيع</label>
                        <div class="flex gap-2 pt-2"><button type="submit" class="flex-1 bg-slate-800 text-white rounded-lg py-2.5 font-bold">حفظ القسم</button><button type="button" onclick="resetCategoryForm()" class="bg-white border border-slate-300 rounded-lg px-4 font-bold">جديد</button></div>
                    </form>
                    <div class="lg:col-span-2 bg-white border border-slate-200 rounded-xl overflow-hidden">
                        <table class="w-full text-sm text-right"><thead class="bg-slate-100 text-slate-600"><tr><th class="p-3">القسم</th><th class="p-3 text-center">الحالة</th><th class="p-3 text-center">الأصناف</th><th class="p-3 text-center">الترتيب</th><th class="p-3 text-center">إجراءات</th></tr></thead><tbody id="categoriesManagerBody"></tbody></table>
                    </div>
                </div>
            </div>
        </div>

        <div id="addProductModal" class="fixed inset-0 z-[300] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4"><div class="bg-white w-full max-w-xl rounded-2xl shadow-2xl overflow-hidden transform scale-95 transition-transform duration-200" id="addProductContent"><div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center"><h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="package" class="w-6 h-6 text-teal-600"></i> بطاقة الصنف</h2><button onclick="closeAddProductModal()" class="text-slate-400 hover:text-red-500 bg-white rounded-full p-1 transition"><i data-lucide="x" class="w-5 h-5"></i></button></div><form id="addProductForm" onsubmit="submitNewProduct(event)" class="p-6 space-y-5"><input type="hidden" id="p_id" value=""><div><label class="block text-sm font-bold text-slate-700 mb-1.5">اسم الصنف *</label><input type="text" id="p_name" required class="w-full border border-slate-300 rounded-lg p-2.5 focus:border-teal-500 focus:outline-none bg-slate-50 font-bold"></div><div class="grid grid-cols-2 gap-5"><div><label class="block text-sm font-bold text-slate-700 mb-1.5">الباركود</label><input type="text" id="p_barcode" class="w-full border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-mono"></div><div><label class="block text-sm font-bold text-slate-700 mb-1.5">القسم (التصنيف) *</label><div class="flex gap-2" id="categorySelectContainer"><select id="p_category" required class="flex-1 border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-bold text-slate-700"></select><button type="button" onclick="toggleNewCategoryInput()" class="bg-slate-100 text-slate-700 px-3 py-2.5 rounded-lg hover:bg-slate-200 border border-slate-200"><i data-lucide="plus" class="w-4 h-4"></i></button></div><div class="flex gap-2 hidden" id="categoryInputContainer"><input type="text" id="p_new_category" placeholder="قسم جديد..." class="flex-1 border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-bold"><button type="button" onclick="confirmNewCategory()" class="bg-teal-600 text-white px-3 py-2.5 rounded-lg"><i data-lucide="check" class="w-4 h-4"></i></button><button type="button" onclick="toggleNewCategoryInput()" class="bg-red-50 text-red-600 px-3 py-2.5 rounded-lg"><i data-lucide="x" class="w-4 h-4"></i></button></div></div></div><div class="grid grid-cols-2 gap-5"><div><label class="block text-sm font-bold text-slate-700 mb-1.5">سعر البيع *</label><input type="number" id="p_price" step="0.01" min="0" required class="w-full border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-mono text-lg text-teal-700 font-bold" dir="ltr"></div><div><label class="block text-sm font-bold text-slate-700 mb-1.5">سعر التكلفة</label><input type="number" id="p_cost" step="0.01" min="0" value="0" class="w-full border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-mono text-slate-500" dir="ltr"></div></div><div class="grid grid-cols-2 gap-5"><div><label class="block text-sm font-bold text-slate-700 mb-1.5">وحدة القياس</label><input type="text" id="p_uom" value="حبة" class="w-full border border-slate-300 rounded-lg p-2.5 bg-slate-50"></div><div><label class="block text-sm font-bold text-slate-700 mb-1.5">المخزون الحالي *</label><input type="number" id="p_stock" value="100" step="0.01" required class="w-full border border-slate-300 rounded-lg p-2.5 bg-slate-50 font-mono font-bold" dir="ltr"></div></div><div class="pt-4 mt-6 flex gap-3"><button type="submit" id="saveProductBtn" class="flex-[2] bg-slate-800 hover:bg-slate-900 text-white font-bold py-3.5 rounded-xl transition-colors flex justify-center items-center gap-2 shadow-md"><i data-lucide="save" class="w-5 h-5"></i> حفظ الصنف</button><button type="button" onclick="closeAddProductModal()" class="flex-1 bg-white border border-slate-300 text-slate-700 font-bold py-3.5 rounded-xl hover:bg-slate-50">إلغاء</button></div></form></div></div>
        
        <div id="inventoryAdjustModal" class="fixed inset-0 z-[400] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div class="bg-white w-full max-w-md rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200" id="inventoryAdjustContent">
                <div class="bg-orange-50 border-b border-orange-200 p-5 flex justify-between items-center shrink-0">
                    <h2 class="text-xl font-black text-orange-800 flex items-center gap-2" id="adjModalTitle"><i data-lucide="alert-triangle" class="w-6 h-6"></i> تسوية المخزون</h2>
                    <button onclick="closeInventoryAdjustModal()" class="text-slate-400 hover:text-red-500 transition bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button>
                </div>
                <form onsubmit="submitInventoryAdjustment(event)" class="p-6 space-y-4">
                    <input type="hidden" id="adj_product_id">
                    <input type="hidden" id="adj_type">
                    <div><span class="block text-sm font-bold text-slate-500 mb-1">اسم الصنف</span><h3 id="adj_product_name" class="font-black text-lg text-slate-800"></h3></div>
                    <div class="flex gap-4">
                        <div class="flex-1"><label class="block text-sm font-bold text-slate-700 mb-1">المخزون الحالي</label><input type="text" id="adj_current_qty" disabled class="w-full border border-slate-200 bg-slate-100 rounded-lg p-3 font-mono font-bold text-slate-500 cursor-not-allowed"></div>
                        <div class="flex-1"><label class="block text-sm font-bold text-orange-700 mb-1" id="adj_input_label">الكمية الجديدة</label><input type="number" step="0.01" min="0" id="adj_new_qty" required class="w-full border border-orange-300 rounded-lg p-3 font-mono font-black text-orange-600 focus:ring-2 focus:ring-orange-200 focus:outline-none"></div>
                    </div>
                    <div><label class="block text-sm font-bold text-slate-700 mb-1">السبب / ملاحظات</label><input type="text" id="adj_notes" required class="w-full border border-slate-300 rounded-lg p-3"></div>
                    <button type="submit" class="w-full bg-orange-500 hover:bg-orange-600 text-white font-bold py-3.5 rounded-xl transition shadow-md flex justify-center items-center gap-2 mt-2"><i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد الحركة</button>
                </form>
            </div>
        </div>

        <div id="shiftModal" class="fixed inset-0 z-[300] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4"><div class="bg-white w-full max-w-md rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200" id="shiftContent"><div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center"><h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="briefcase" class="w-6 h-6 text-teal-600"></i> إدارة الوردية</h2><button onclick="closeShiftModal()" class="text-slate-400 hover:text-red-500 transition bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div><div id="shiftOpenView" class="p-8 hidden text-center"><div class="w-20 h-20 bg-slate-100 text-slate-400 rounded-full flex items-center justify-center mx-auto mb-4"><i data-lucide="lock" class="w-10 h-10"></i></div><p class="text-slate-600 mb-6 font-bold">الوردية الحالية مغلقة. افتح الوردية لبدء المبيعات.</p><button onclick="openShift()" id="btnOpenShift" class="w-full bg-teal-600 hover:bg-teal-700 text-white font-bold py-4 rounded-xl shadow-md">فتح وردية جديدة</button></div><div id="shiftCloseView" class="p-6 hidden flex flex-col gap-5"><div class="bg-emerald-50 border border-emerald-100 text-emerald-800 p-4 rounded-xl text-sm font-bold flex justify-between items-center shadow-sm"><span>المبلغ المتوقع:</span><span id="shiftExpectedCash" class="font-mono text-xl font-black">0.00</span></div><div class="border border-orange-200 rounded-xl p-5 bg-orange-50/50"><h4 class="font-bold text-orange-800 mb-3 text-sm flex items-center gap-1.5"><i data-lucide="banknote" class="w-4 h-4"></i> سحب مصروف يومي</h4><div class="flex gap-2 mb-3"><input type="number" id="expAmount" placeholder="المبلغ" class="w-1/3 border border-orange-200 rounded-lg p-2.5 font-mono" dir="ltr"><input type="text" id="expReason" placeholder="سبب السحب" class="w-2/3 border border-orange-200 rounded-lg p-2.5"></div><button onclick="submitExpense()" class="w-full bg-orange-500 hover:bg-orange-600 text-white text-xs font-bold py-2.5 rounded-lg shadow-sm">تسجيل المصروف</button></div><div><label class="block text-sm font-bold text-slate-700 mb-2">المبلغ الفعلي في الدرج *</label><input type="number" id="actualCashInput" step="0.01" class="w-full border border-slate-300 rounded-xl p-4 text-2xl font-black font-mono text-center bg-slate-50" dir="ltr"></div><button onclick="closeShift()" id="btnCloseShift" class="w-full bg-slate-800 hover:bg-slate-900 text-white font-bold py-4 rounded-xl flex justify-center gap-2"><i data-lucide="stop-circle" class="w-6 h-6"></i> إغلاق الوردية (Z-Report)</button></div></div></div>
        
        <div id="zReportModal" class="fixed inset-0 z-[400] bg-slate-900/80 backdrop-blur-sm hidden flex items-center justify-center p-4"><div id="zReportContent" class="flex flex-col items-center transform transition-transform scale-95 duration-200 bg-white p-6 rounded-2xl shadow-2xl"><div class="flex justify-between w-full mb-4 items-center"><h3 class="font-bold text-lg text-slate-800">تقرير الوردية (Z-Report)</h3><button onclick="closeZReport()" class="text-slate-400 hover:text-red-500 bg-slate-100 rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div><div class="thermal-receipt text-xs relative rounded flex flex-col max-h-[70vh] overflow-hidden w-[350px]"><div class="shrink-0 text-center mb-4"><h2 class="text-xl font-bold mb-1">Z-Report</h2><p class="text-[10px] text-gray-500" id="zCompanyName"></p></div><div class="thermal-dashed"></div><div class="overflow-y-auto hide-scrollbar flex-1 min-h-0 space-y-2 text-[11px]" id="zReportData"></div><div class="shrink-0 mt-2"><div class="thermal-dashed"></div><p class="text-center text-[10px] mt-2">نهاية التقرير</p></div></div><div class="mt-6 flex gap-3 w-full"><button onclick="printZReport()" class="flex-1 bg-slate-800 text-white py-3.5 rounded-xl font-bold shadow-md"><i data-lucide="printer" class="w-5 h-5 inline"></i> طباعة التقرير</button></div></div></div>

        <div id="customerModal" class="fixed inset-0 z-[300] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div class="bg-white w-full max-w-2xl rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200" id="customerContent">
                <div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center"><h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="users" class="w-6 h-6 text-teal-600"></i> العملاء</h2><button onclick="closeCustomerModal()" class="text-slate-400 hover:text-red-500 transition bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                <div class="p-4 flex gap-3 border-b border-slate-100 bg-white">
                    <div class="relative flex-1"><i data-lucide="search" class="w-5 h-5 absolute right-3 top-3 text-slate-400"></i><input type="text" id="customerSearchBox" onkeyup="handleCustomerSearch(event)" placeholder="البحث..." class="w-full bg-slate-50 border border-slate-300 rounded-xl p-3 pr-10 pl-4 focus:outline-none focus:border-teal-500 font-bold"></div>
                    <button onclick="selectCustomer(null, 'عميل نقدي')" class="bg-slate-100 hover:bg-slate-200 text-slate-800 px-5 py-3 rounded-xl font-bold transition">نقدي</button>
                </div>
                <div class="flex-1 overflow-y-auto max-h-[50vh] bg-slate-50 p-5"><div id="customersGrid" class="grid grid-cols-1 md:grid-cols-2 gap-4"></div></div>
            </div>
        </div>


        <div id="customersManagerModal" class="fixed inset-0 z-[360] bg-slate-900/80 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <div id="customersManagerContent" class="bg-white w-full max-w-7xl h-[90vh] rounded-2xl shadow-2xl flex flex-col overflow-hidden transform scale-95 transition-transform duration-200">
                <div class="bg-slate-50 border-b border-slate-200 p-5 flex justify-between items-center shrink-0">
                    <h2 class="text-xl font-black text-slate-800 flex items-center gap-2"><i data-lucide="users-round" class="w-6 h-6 text-sky-600"></i> إدارة العملاء والآجل</h2>
                    <button onclick="closeCustomerManagerModal()" class="text-slate-400 hover:text-red-500 bg-white rounded-full p-1"><i data-lucide="x" class="w-5 h-5"></i></button>
                </div>
                <div class="grid grid-cols-1 lg:grid-cols-3 gap-4 p-4 bg-slate-50 flex-1 overflow-hidden">
                    <div class="bg-white border border-slate-200 rounded-xl flex flex-col overflow-hidden">
                        <div class="p-3 border-b border-slate-100 flex gap-2">
                            <input id="crmCustomerSearch" onkeyup="handleCrmCustomerSearch(event)" placeholder="بحث بالاسم أو الجوال" class="flex-1 border border-slate-300 rounded-lg p-2.5 font-bold bg-slate-50">
                            <button onclick="openCrmCustomerForm()" class="bg-sky-600 text-white px-4 rounded-lg font-bold hover:bg-sky-700">جديد</button>
                        </div>
                        <div id="crmCustomersList" class="flex-1 overflow-auto divide-y divide-slate-100"></div>
                    </div>
                    <div class="lg:col-span-2 bg-white border border-slate-200 rounded-xl flex flex-col overflow-hidden">
                        <div id="crmEmptyState" class="flex-1 flex flex-col items-center justify-center text-slate-400">
                            <i data-lucide="user-search" class="w-14 h-14 mb-3 opacity-40"></i>
                            <p class="font-black text-lg">اختر عميل لعرض كشف الحساب أو أضف عميل جديد</p>
                        </div>
                        <div id="crmDetailsPanel" class="hidden flex-1 flex flex-col overflow-hidden">
                            <div class="p-4 border-b border-slate-100 bg-slate-50 flex flex-col md:flex-row justify-between gap-3">
                                <div>
                                    <h3 id="crmCustomerName" class="text-2xl font-black text-slate-800"></h3>
                                    <div class="text-sm text-slate-500 font-bold mt-1"><span id="crmCustomerPhone"></span> · نقاط: <span id="crmCustomerPoints"></span> · الحالة: <span id="crmCustomerStatus"></span></div>
                                </div>
                                <div class="grid grid-cols-2 md:grid-cols-4 gap-2 text-center min-w-[420px]">
                                    <div class="bg-white rounded-lg border p-2"><div class="text-xs text-slate-500 font-bold">الرصيد</div><div id="crmCustomerBalance" class="font-mono font-black text-rose-600"></div></div>
                                    <div class="bg-white rounded-lg border p-2"><div class="text-xs text-slate-500 font-bold">حد الائتمان</div><div id="crmCustomerLimit" class="font-mono font-black"></div></div>
                                    <div class="bg-white rounded-lg border p-2"><div class="text-xs text-slate-500 font-bold">آخر شراء</div><div id="crmCustomerLast" class="font-mono text-xs font-bold"></div></div>
                                    <button onclick="printCustomerStatement()" class="bg-slate-800 hover:bg-slate-900 text-white rounded-lg font-bold flex items-center justify-center gap-1"><i data-lucide="printer" class="w-4 h-4"></i> طباعة</button>
                                </div>
                            </div>
                            <div class="p-4 border-b border-slate-100 grid grid-cols-1 md:grid-cols-4 gap-3 bg-white">
                                <button onclick="openCrmCustomerForm(true)" class="bg-sky-50 text-sky-700 border border-sky-100 rounded-lg py-2.5 font-bold hover:bg-sky-100">تعديل بيانات العميل</button>
                                <button onclick="openCustomerPaymentBox()" class="bg-emerald-50 text-emerald-700 border border-emerald-100 rounded-lg py-2.5 font-bold hover:bg-emerald-100">تسجيل سداد</button>
                                <button onclick="openCustomerOpeningBalanceBox()" class="bg-amber-50 text-amber-700 border border-amber-100 rounded-lg py-2.5 font-bold hover:bg-amber-100">رصيد افتتاحي</button>
                                <button onclick="deleteCrmCustomer()" class="bg-rose-50 text-rose-700 border border-rose-100 rounded-lg py-2.5 font-bold hover:bg-rose-100">حذف / إيقاف</button>
                            </div>
                            <div class="p-4 border-b border-slate-100 bg-slate-50 grid grid-cols-1 md:grid-cols-4 gap-2">
                                <input id="reprintInvoiceNumber" type="number" placeholder="رقم فاتورة لإعادة الطباعة" class="md:col-span-2 border border-slate-300 rounded-lg p-2.5 font-mono bg-white" dir="ltr">
                                <button onclick="reprintInvoiceFromCrm('a4')" class="bg-blue-600 text-white rounded-lg font-bold hover:bg-blue-700">طباعة فاتورة A4</button>
                                <button onclick="reprintInvoiceFromCrm('thermal')" class="bg-slate-700 text-white rounded-lg font-bold hover:bg-slate-800">إيصال حراري</button>
                            </div>
                            <div class="flex-1 overflow-auto p-4 bg-slate-50">
                                <h4 class="font-black text-slate-700 mb-3">كشف حساب العميل</h4>
                                <table class="w-full text-sm text-right bg-white border border-slate-200 rounded-xl overflow-hidden">
                                    <thead class="bg-slate-100 text-slate-600"><tr><th class="p-3">التاريخ</th><th class="p-3">الحركة</th><th class="p-3 text-center">مدين</th><th class="p-3 text-center">دائن</th><th class="p-3 text-center">الرصيد</th><th class="p-3">ملاحظات</th></tr></thead>
                                    <tbody id="crmLedgerBody" class="divide-y divide-slate-100"></tbody>
                                </table>
                            </div>
                        </div>
                    </div>
                </div>
            </div>
        </div>

        <div id="crmCustomerFormModal" class="fixed inset-0 z-[430] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <form id="crmCustomerForm" onsubmit="submitCrmCustomerForm(event)" class="bg-white w-full max-w-lg rounded-2xl shadow-2xl overflow-hidden">
                <div class="p-5 bg-slate-50 border-b flex justify-between items-center"><h3 id="crmCustomerFormTitle" class="font-black text-xl text-slate-800">عميل جديد</h3><button type="button" onclick="closeCrmCustomerForm()" class="text-slate-400 hover:text-red-500"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                <div class="p-5 space-y-4">
                    <input type="hidden" id="crmCustomerId">
                    <div><label class="block text-xs font-bold text-slate-600 mb-1">اسم العميل *</label><input id="crmCustomerFormName" required class="w-full border border-slate-300 rounded-lg p-3 font-bold"></div>
                    <div><label class="block text-xs font-bold text-slate-600 mb-1">رقم الجوال</label><input id="crmCustomerFormPhone" class="w-full border border-slate-300 rounded-lg p-3 font-mono" dir="ltr"></div>
                    <div><label class="block text-xs font-bold text-slate-600 mb-1">حد الائتمان - صفر يعني غير محدود</label><input id="crmCustomerFormLimit" type="number" step="0.01" value="0" class="w-full border border-slate-300 rounded-lg p-3 font-mono" dir="ltr"></div>
                    <label class="flex items-center gap-2 text-sm font-bold text-slate-700 bg-slate-50 border border-slate-200 rounded-lg p-3"><input type="checkbox" id="crmCustomerFormActive" checked class="w-5 h-5"> العميل نشط ويسمح له بالبيع الآجل</label>
                </div>
                <div class="p-5 border-t bg-slate-50 flex gap-2"><button type="submit" class="flex-1 bg-sky-600 text-white rounded-lg py-3 font-bold">حفظ</button><button type="button" onclick="closeCrmCustomerForm()" class="px-5 bg-white border border-slate-300 rounded-lg font-bold">إلغاء</button></div>
            </form>
        </div>

        <div id="crmSmallActionModal" class="fixed inset-0 z-[440] bg-slate-900/70 backdrop-blur-sm hidden flex items-center justify-center p-4">
            <form id="crmSmallActionForm" onsubmit="submitCrmSmallAction(event)" class="bg-white w-full max-w-md rounded-2xl shadow-2xl overflow-hidden">
                <div class="p-5 bg-slate-50 border-b flex justify-between items-center"><h3 id="crmSmallActionTitle" class="font-black text-xl text-slate-800"></h3><button type="button" onclick="closeCrmSmallAction()" class="text-slate-400 hover:text-red-500"><i data-lucide="x" class="w-5 h-5"></i></button></div>
                <div class="p-5 space-y-4">
                    <input type="hidden" id="crmSmallActionType">
                    <div><label class="block text-xs font-bold text-slate-600 mb-1">المبلغ *</label><input id="crmSmallActionAmount" required type="number" step="0.01" class="w-full border border-slate-300 rounded-lg p-3 font-mono" dir="ltr"></div>
                    <div id="crmSmallPaymentMethodBox"><label class="block text-xs font-bold text-slate-600 mb-1">طريقة السداد</label><select id="crmSmallActionMethod" class="w-full border border-slate-300 rounded-lg p-3 font-bold"><option value="Cash">نقدي</option><option value="Mada">مدى</option></select></div>
                    <div><label class="block text-xs font-bold text-slate-600 mb-1">ملاحظات</label><input id="crmSmallActionNotes" class="w-full border border-slate-300 rounded-lg p-3"></div>
                </div>
                <div class="p-5 border-t bg-slate-50 flex gap-2"><button type="submit" class="flex-1 bg-emerald-600 text-white rounded-lg py-3 font-bold">اعتماد</button><button type="button" onclick="closeCrmSmallAction()" class="px-5 bg-white border border-slate-300 rounded-lg font-bold">إلغاء</button></div>
            </form>
        </div>

        <script>
            window.lucide = window.lucide || { createIcons: function(){} };
            lucide.createIcons();
            let products = [], cart = [], categories = ['الكل'], activeCategory = 'الكل', ws, currentSearchQuery = '', currentApp = 'pos';
            let selectedCartItemId = null, numpadMode = 'qty', numpadBuffer = '';
            let globalDiscountAmount = 0.0;
            let currentShiftId = null, currentShiftState = 'Closed', currentShiftData = null, cashierName = 'مدير النظام';
            let currentCustomerId = null, confirmPaymentMethod = 'Cash';
            let financeEmployees = [], managerProductsList = [];
            let allowNegativeStock = false;
            let poCart = [], suppliersList = [], purchaseReturnContext = null;
            let appZoom = parseFloat(localStorage.getItem('erp_app_zoom') || '1') || 1;

            // Global UI formatting helpers used by purchase returns and other screens.
            // Keeping these global prevents errors like: safe is not defined.
            function safe(v) {
                if (v === null || v === undefined || v === '') return '-';
                return String(v).replace(/[&<>"]/g, s => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[s]));
            }
            function money(v) { return Number(v || 0).toFixed(2); }
            function num(v) { return Number(v || 0).toFixed(2).replace(/[.]00$/, ''); }

            function applyAppZoom() {
                appZoom = Math.max(0.8, Math.min(1.4, Number(appZoom.toFixed(2))));
                const main = document.getElementById('mainApp');
                if(main) main.style.zoom = appZoom;
                const label = document.getElementById('zoomPercent');
                if(label) label.innerText = `${Math.round(appZoom * 100)}%`;
            }
            function changeAppZoom(delta) {
                appZoom = Math.max(0.8, Math.min(1.4, Number((appZoom + delta).toFixed(2))));
                localStorage.setItem('erp_app_zoom', appZoom.toString());
                applyAppZoom();
            }
            function resetAppZoom() {
                appZoom = 1;
                localStorage.setItem('erp_app_zoom', '1');
                applyAppZoom();
            }

            function showToast(message, type = 'success') {
                try { document.getElementById(type === 'error' ? 'beepError' : 'beepSuccess').play(); } catch(e){}
                const container = document.getElementById('toast-container');
                const toast = document.createElement('div'); toast.className = `toast ${type}`;
                toast.innerHTML = `<div class="flex items-center gap-2"><i data-lucide="${type==='success'?'check-circle':type==='error'?'alert-circle':'info'}" class="w-5 h-5"></i> ${message}</div>`;
                container.appendChild(toast); lucide.createIcons({root: toast});
                setTimeout(() => toast.classList.add('show'), 10);
                setTimeout(() => { toast.classList.remove('show'); setTimeout(() => toast.remove(), 300); }, 3000);
            }

            document.addEventListener('keydown', function(e) {
                if(currentApp !== 'pos' || !document.getElementById('receiptModal').classList.contains('hidden') || !document.getElementById('checkoutConfirmModal').classList.contains('hidden')) return;
                if(document.activeElement.tagName === 'INPUT' && document.activeElement.id !== 'searchBox') return; 
                if (e.key === 'F8') { e.preventDefault(); quickCheckout('Cash'); }
                if (e.key === 'F9') { e.preventDefault(); quickCheckout('Mada'); }
                if (e.key === 'F12') { e.preventDefault(); clearCart(); }
            });

            window.onload = function() {
                if(localStorage.getItem('erp_logged_in') === 'true') {
                    document.getElementById('loginScreen').classList.add('hidden');
                    document.getElementById('mainApp').classList.remove('hidden', 'opacity-0');
                    applyAppZoom();
                    cashierName = localStorage.getItem('pos_cashier_name') || 'مدير النظام';
                    document.getElementById('lblSwitcherUser').innerText = cashierName;
                    initApp();
                }
            };

            async function login() {
                let pin = document.getElementById('pinInput').value.trim().replace(/[٠-٩]/g, d => '٠١٢٣٤٥٦٧٨٩'.indexOf(d));
                try {
                    const res = await fetch('/api/pos/auth', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ pin_code: pin }) });
                    if(!res.ok) throw new Error("رمز الدخول غير صحيح");
                    const data = await res.json();
                    localStorage.setItem('erp_logged_in', 'true');
                    localStorage.setItem('pos_cashier_name', data.name);
                    cashierName = data.name;
                    document.getElementById('lblSwitcherUser').innerText = cashierName;
                    if(data.role !== 'Admin') document.querySelectorAll('.admin-only').forEach(el => el.classList.add('hidden')); else document.querySelectorAll('.admin-only').forEach(el => el.classList.remove('hidden'));
                    document.getElementById('loginScreen').classList.add('hidden'); document.getElementById('mainApp').classList.remove('hidden', 'opacity-0');
                    applyAppZoom();
                    initApp();
                } catch(e) { showToast(e.message, 'error'); document.getElementById('pinInput').value = ''; }
            }

            function logout() { localStorage.removeItem('erp_logged_in'); localStorage.removeItem('pos_cashier_name'); window.location.reload(); }
            
            function openAppSwitcher() { document.getElementById('appSwitcher').classList.remove('hidden', 'opacity-0'); }
            function closeAppSwitcher() { document.getElementById('appSwitcher').classList.add('opacity-0'); setTimeout(() => document.getElementById('appSwitcher').classList.add('hidden'), 300); }
            
            function openApp(appId) {
                closeAppSwitcher(); document.querySelectorAll('.app-view').forEach(v => v.classList.add('hidden'));
                const names = { 'pos': 'نقطة البيع (POS)', 'purchases': 'المخزون والشراء', 'finance': 'المالية والتقارير', 'products': 'إدارة البضاعة', 'users': 'صلاحيات النظام', 'settings': 'الإعدادات', 'quotations': 'عروض الأسعار' };
                document.getElementById('currentAppName').innerHTML = `سجل <span class="font-normal text-slate-500 text-sm hidden sm:inline">${names[appId]||''}</span>`;
                if(['pos', 'purchases', 'settings', 'users', 'products', 'finance', 'quotations'].includes(appId)) {
                    document.getElementById(`view-${appId}`).classList.remove('hidden'); currentApp = appId;
                    document.getElementById('globalSearchContainer').classList.toggle('hidden', appId !== 'pos');
                    if(appId === 'settings') fetchSettingsData(); if(appId === 'users') fetchUsersData(); if(appId === 'products') fetchManagerProducts(); if(appId === 'finance') initFinanceView(); if(appId === 'quotations') fetchQuotations(); if(appId === 'purchases') initPurchasesView();
                } else {
                    document.getElementById('view-pos').classList.remove('hidden'); currentApp = 'pos'; document.getElementById('globalSearchContainer').classList.remove('hidden');
                    if(appId === 'returns') openReturnModal();
                    if(appId === 'customers_db') openCustomerManagerModal();
                }
            }

            function initApp() { applyAppZoom(); fetchCategories(); fetchProducts(); checkShiftStatus(); connectWebSocket(); fetchSettingsData(); }

            function connectWebSocket() {
                ws = new WebSocket(`${window.location.protocol === 'https:' ? 'wss:' : 'ws:'}//${window.location.host}/ws/pos`);
                ws.onopen = () => { document.getElementById('wsIndicator').className = 'w-2.5 h-2.5 rounded-full bg-emerald-500 shadow-[0_0_8px_rgba(16,185,129,0.8)]'; };
                ws.onclose = () => { document.getElementById('wsIndicator').className = 'w-2.5 h-2.5 rounded-full bg-red-500 shadow-[0_0_8px_rgba(239,68,68,0.8)]'; setTimeout(connectWebSocket, 5000); };
                ws.onmessage = (event) => { const msg = JSON.parse(event.data); if(msg.type === 'PRODUCT_UPDATE') { fetchCategories(); if(currentApp === 'pos') fetchProducts(); if(currentApp === 'products') fetchManagerProducts(); if(currentApp === 'purchases') fetchPOProducts(); } };
            }

            async function fetchCategories() { try { const res = await fetch('/api/pos/categories'); categories = ['الكل', ...(await res.json())]; renderCategories(); } catch(e) {} }
            
            let searchTimeout; 
            function handleSearch(event) { clearTimeout(searchTimeout); const q = event.target.value.trim(); if (event.key === 'Enter') { currentSearchQuery = q; fetchProducts(); return; } searchTimeout = setTimeout(() => { currentSearchQuery = q; fetchProducts(); }, 400); }

            async function fetchProducts() {
                document.getElementById('skeletonGrid').classList.remove('hidden'); document.getElementById('productsGrid').classList.add('hidden');
                try {
                    const res = await fetch(`/api/pos/search?q=${encodeURIComponent(currentSearchQuery)}&category=${encodeURIComponent(activeCategory)}&limit=100`);
                    const data = await res.json(); products = data.products;
                    if(data.total_count === 1 && currentSearchQuery !== '' && products[0].barcode === currentSearchQuery) { addToCart(products[0]); try{document.getElementById('beepSuccess').play()}catch(e){} document.getElementById('searchBox').value = ''; currentSearchQuery = ''; fetchProducts(); } else { renderProducts(); }
                } catch (e) {} finally { document.getElementById('skeletonGrid').classList.add('hidden'); document.getElementById('productsGrid').classList.remove('hidden'); }
            }

            function renderCategories() {
                let html = ''; categories.forEach(c => { const btnClass = c === activeCategory ? 'bg-slate-800 text-white font-bold' : 'bg-white text-slate-600 border border-slate-200'; html += `<button onclick="setCategory('${c}')" class="px-5 py-2 rounded-xl text-sm whitespace-nowrap transition ${btnClass}">${c}</button>`; });
                document.getElementById('categoriesBox').innerHTML = html;
            }
            function setCategory(cat) { activeCategory = cat; document.getElementById('searchBox').value = ''; currentSearchQuery = ''; renderCategories(); fetchProducts(); }

            function renderProducts() {
                const grid = document.getElementById('productsGrid'); let html = '';
                products.forEach(p => {
                    const isOutOfStock = p.stock_quantity <= 0 && !allowNegativeStock;
                    const opacityClass = isOutOfStock ? 'opacity-50 grayscale' : '';
                    const stockLabel = p.stock_quantity <= 0 ? '<div class="absolute top-0 right-0 bg-red-500 text-white text-[10px] px-2 py-0.5 rounded-bl-lg font-bold">نفد</div>' : `<div class="absolute top-0 right-0 bg-slate-100 text-slate-500 border-b border-l border-slate-200 text-[10px] px-1.5 py-0.5 rounded-bl-lg font-bold">${p.stock_quantity}</div>`;
                    html += `<div onclick="handleAddProductClick(${p.id}, ${isOutOfStock})" class="odoo-card ${opacityClass} relative">${stockLabel}<div class="odoo-card-img"><span class="text-xs font-bold opacity-30 truncate px-2">${p.category}</span></div><div class="p-3 flex-1 flex flex-col justify-between"><div class="text-xs font-bold text-slate-800 leading-snug line-clamp-2">${p.name}</div><div class="text-teal-600 font-black text-sm mt-1.5" dir="ltr">${p.price.toFixed(2)}</div></div></div>`;
                });
                grid.innerHTML = html;
            }

            function handleAddProductClick(id, isOutOfStock) { if (isOutOfStock) { showToast("المخزون لا يكفي", "error"); return; } const p = products.find(x => x.id === id); if (p) { addToCart(p); try{document.getElementById('beepSuccess').play()}catch(e){} } }

            function addToCart(product) {
                const exist = cart.find(x => x.product_id === product.id);
                if(exist) { exist.quantity++; selectedCartItemId = exist.product_id; } else { cart.push({ product_id: product.id, name: product.name, price: product.price, original_price: product.price, cost_price: product.cost_price, uom: product.uom, quantity: 1, is_taxable: product.is_taxable }); selectedCartItemId = product.id; }
                numpadBuffer = ''; renderCart();
            }

            function selectCartItem(id) { selectedCartItemId = id; numpadBuffer = ''; renderCart(); }
            function setNumpadMode(mode) { numpadMode = mode; numpadBuffer = ''; document.querySelectorAll('.numpad-mode').forEach(b => b.classList.remove('active')); document.getElementById(`mode-${mode}`).classList.add('active'); }

            function numpadPress(val) {
                if (!selectedCartItemId) return; const item = cart.find(i => i.product_id === selectedCartItemId); if (!item) return;
                if (val === 'backspace') numpadBuffer = numpadBuffer.slice(0, -1); else if (val === '+/-') numpadBuffer = numpadBuffer.startsWith('-') ? numpadBuffer.substring(1) : '-' + numpadBuffer; else { if (val === '.' && numpadBuffer.includes('.')) return; numpadBuffer += val; }
                let numValue = parseFloat(numpadBuffer); if (isNaN(numValue)) numValue = 0;
                if (numpadMode === 'qty') { item.quantity = numValue; if(numpadBuffer === '') item.quantity = 1; } 
                else if (numpadMode === 'price') { if (numValue < item.cost_price && numpadBuffer !== '') { showToast(`تنبيه: السعر أقل من التكلفة (${item.cost_price})`, 'error'); numpadBuffer = ''; } else { item.price = numValue; } }
                renderCart();
            }

            function removeFromCart(id, event) { if(event) event.stopPropagation(); cart = cart.filter(i => i.product_id !== id); if (selectedCartItemId === id) selectedCartItemId = null; renderCart(); }
            
            function promptDiscount() {
                const subtotal = cart.reduce((acc, item) => acc + (item.price * item.quantity), 0);
                if (subtotal === 0) { showToast("السلة فارغة", "error"); return; }
                const val = prompt(`أدخل مبلغ الخصم بالريال (الإجمالي قبل الخصم: ${subtotal.toFixed(2)}):`, globalDiscountAmount);
                if (val !== null) {
                    const parsed = parseFloat(val);
                    if (!isNaN(parsed) && parsed >= 0 && parsed <= subtotal) {
                        globalDiscountAmount = parsed;
                        renderCart();
                    } else { showToast("مبلغ غير صحيح أو أكبر من الإجمالي", "error"); }
                }
            }

            function clearCart() { cart = []; selectedCartItemId = null; numpadBuffer = ''; globalDiscountAmount = 0.0; renderCart(); }
            
            function renderCart() {
                const container = document.getElementById('cartList'); let html = '', sub = 0;
                if(cart.length === 0) { html = `<li class="p-8 text-center text-slate-400 text-sm mt-4">السلة فارغة</li>`; globalDiscountAmount = 0.0; } else {
                    cart.forEach(item => {
                        const total = item.price * item.quantity; sub += total;
                        const activeClass = item.product_id === selectedCartItemId ? 'active' : '';
                        html += `<li onclick="selectCartItem(${item.product_id})" class="cart-item ${activeClass} flex flex-col p-3 border-b border-slate-100"><div class="flex justify-between items-start mb-1.5"><span class="font-bold text-sm text-slate-800">${item.name}</span><span class="font-black text-sm font-mono text-slate-900">${total.toFixed(2)}</span></div><div class="flex justify-between items-center text-xs text-slate-500"><div><span class="font-black">${item.quantity}</span> x <span class="font-bold">${item.price.toFixed(2)}</span></div><button onclick="removeFromCart(${item.product_id}, event)" class="text-slate-300 hover:text-red-500 p-1.5 border border-slate-200 rounded"><i data-lucide="trash" class="w-3 h-3"></i></button></div></li>`;
                    });
                }
                container.innerHTML = html; lucide.createIcons({ root: container });
                
                let netSubtotal = sub - globalDiscountAmount;
                if (netSubtotal < 0) netSubtotal = 0;
                document.getElementById('grandTotal').innerText = netSubtotal.toFixed(2);
                
                const discRow = document.getElementById('discountDisplayRow');
                if (globalDiscountAmount > 0) {
                    discRow.classList.remove('hidden');
                    document.getElementById('discountTotal').innerText = `-${globalDiscountAmount.toFixed(2)}`;
                } else { discRow.classList.add('hidden'); }
                
                const cartContainer = document.getElementById('cartContainer'); cartContainer.scrollTop = cartContainer.scrollHeight; 
            }

            function paymentMethodLabel(method) { return method === 'Cash' ? 'نقدي' : (method === 'Mada' ? 'مدى' : 'آجل'); }
            function setConfirmPaymentMethod(method) {
                confirmPaymentMethod = method || 'Cash';
                const badge = document.getElementById('confirmPaymentMethodBadge');
                if(badge) badge.innerText = paymentMethodLabel(confirmPaymentMethod);
                if(confirmPaymentMethod === 'Credit' && !currentCustomerId) {
                    showToast('البيع الآجل يتطلب اختيار عميل أولاً', 'error');
                }
            }
            function quickCheckout(method) {
                confirmPaymentMethod = method || 'Cash';
                if(method === 'Credit' && !currentCustomerId) { showToast('البيع الآجل يتطلب اختيار عميل أولاً', 'error'); openCustomerModal(); return; }
                processCheckout();
            }
            function processCheckout() {
                if (currentShiftState !== 'Open') { showToast('الوردية مغلقة!', 'error'); openShiftModal(); return; }
                if(cart.filter(i => i.quantity > 0).length === 0) { showToast('السلة فارغة', 'error'); return; }
                if(confirmPaymentMethod === 'Credit' && !currentCustomerId) { showToast('البيع الآجل يتطلب اختيار عميل أولاً', 'error'); openCustomerModal(); return; }
                const modal = document.getElementById('checkoutConfirmModal');
                const content = document.getElementById('checkoutConfirmContent');
                if(!modal || !content) { showToast('نافذة تأكيد الدفع غير جاهزة. أعد تشغيل النظام.', 'error'); return; }
                document.getElementById('confirmAmount').innerText = document.getElementById('grandTotal').innerText;
                document.getElementById('confirmPaymentMethodBadge').innerText = paymentMethodLabel(confirmPaymentMethod || 'Cash');
                modal.classList.remove('hidden'); setTimeout(() => content.classList.remove('scale-95'), 50);
            }
            function closeCheckoutConfirm() {
                const content = document.getElementById('checkoutConfirmContent');
                const modal = document.getElementById('checkoutConfirmModal');
                if(content) content.classList.add('scale-95');
                if(modal) setTimeout(() => modal.classList.add('hidden'), 200);
            }

            // =========================================================
            // نظام طباعة حديث ومعزول داخل iframe
            // يحل مشكلة الطباعة الفارغة لأننا لا نعتمد على إخفاء/إظهار عناصر الصفحة الأصلية.
            // =========================================================
            function printableCss(type='a4') {
                const pageSize = type === 'thermal' ? '80mm auto' : 'A4';
                const pageMargin = type === 'thermal' ? '2mm' : '10mm';
                return `
                    @page { size: ${pageSize}; margin: ${pageMargin}; }
                    * { box-sizing: border-box; -webkit-print-color-adjust: exact !important; print-color-adjust: exact !important; }
                    html, body { margin:0; padding:0; background:#fff; color:#0f172a; font-family: Tahoma, Arial, sans-serif; direction:rtl; }
                    body { font-size: 12px; line-height:1.55; }
                    .print-shell { width:100%; margin:0 auto; }
                    .a4-paper { width:190mm; min-height:auto; margin:0 auto; padding:0; background:#fff; color:#0f172a; box-shadow:none !important; border:none !important; }
                    .a4-paper::before { content:''; display:block; height:5px; border-radius:8px; background:linear-gradient(90deg,#0f766e,#2563eb,#7c3aed); margin-bottom:14px; }
                    .thermal-receipt { width:76mm; margin:0 auto; padding:2mm; background:#fff; color:#000; border:none !important; box-shadow:none !important; font-family:'Courier New', Tahoma, monospace; font-size:11px; }
                    .thermal-receipt h1, .thermal-receipt h2, .thermal-receipt h3 { margin:0 0 5px; text-align:center; }
                    .thermal-dashed { border-bottom:1px dashed #000; margin:7px 0; }
                    h1,h2,h3,h4,p { margin-top:0; }
                    h1 { font-size:26px; font-weight:900; color:#0f172a; margin-bottom:4px; }
                    h2 { font-size:18px; font-weight:900; color:#0f766e; margin-bottom:5px; }
                    h3 { font-size:14px; font-weight:900; color:#334155; margin:10px 0 7px; }
                    table { width:100%; border-collapse:collapse; margin:10px 0 16px; page-break-inside:auto; }
                    thead { display:table-header-group; }
                    tr { page-break-inside:avoid; page-break-after:auto; }
                    th { background:#0f172a !important; color:#fff !important; font-weight:800; padding:8px; border:1px solid #1e293b; text-align:center; }
                    td { padding:7px 8px; border:1px solid #cbd5e1; vertical-align:top; }
                    tbody tr:nth-child(even) td { background:#f8fafc !important; }
                    .thermal-receipt table { margin:6px 0; font-size:10px; }
                    .thermal-receipt th { background:#fff !important; color:#000 !important; border-bottom:1px solid #000; border-top:none; border-left:none; border-right:none; padding:3px 1px; }
                    .thermal-receipt td { border:none; padding:2px 1px; background:#fff !important; }
                    .font-black { font-weight:900; } .font-bold { font-weight:700; } .font-mono { font-family:'Courier New', monospace; }
                    .text-center { text-align:center; } .text-right { text-align:right; } .text-left { text-align:left; }
                    .flex { display:flex; } .items-center { align-items:center; } .items-start { align-items:flex-start; } .justify-between { justify-content:space-between; } .justify-end { justify-content:flex-end; }
                    .grid { display:grid; } .grid-cols-2 { grid-template-columns:repeat(2,1fr); } .grid-cols-3 { grid-template-columns:repeat(3,1fr); } .grid-cols-4 { grid-template-columns:repeat(4,1fr); }
                    .gap-2 { gap:8px; } .gap-3 { gap:12px; } .gap-4 { gap:16px; } .gap-5 { gap:20px; } .gap-6 { gap:24px; }
                    .p-1{padding:4px}.p-2{padding:8px}.p-3{padding:12px}.p-4{padding:16px}.p-5{padding:20px}.p-6{padding:24px}.p-8{padding:32px}
                    .pt-2{padding-top:8px}.pt-3{padding-top:12px}.pb-1{padding-bottom:4px}.pb-4{padding-bottom:16px}.pb-6{padding-bottom:24px}
                    .m-auto{margin:auto}.mb-1{margin-bottom:4px}.mb-2{margin-bottom:8px}.mb-3{margin-bottom:12px}.mb-4{margin-bottom:16px}.mb-5{margin-bottom:20px}.mb-6{margin-bottom:24px}.mb-8{margin-bottom:32px}.mt-1{margin-top:4px}.mt-2{margin-top:8px}.mt-3{margin-top:12px}.mt-4{margin-top:16px}.mt-6{margin-top:24px}.mt-8{margin-top:32px}.mt-20{margin-top:80px}
                    .w-full{width:100%}.w-10{width:40px}.w-12{width:48px}.w-16{width:64px}.w-20{width:80px}.w-24{width:96px}.w-28{width:112px}.w-48{width:192px}.w-80{width:320px}.w-1\\/2{width:50%}.w-1\\/3{width:33.333%}.w-2\\/3{width:66.666%}
                    .rounded,.rounded-lg,.rounded-xl,.rounded-2xl{border-radius:12px}.border{border:1px solid #cbd5e1}.border-b{border-bottom:1px solid #cbd5e1}.border-b-2{border-bottom:2px solid #0f172a}.border-t{border-top:1px solid #cbd5e1}.border-l{border-left:1px solid #cbd5e1}
                    .bg-white{background:#fff!important}.bg-slate-50{background:#f8fafc!important}.bg-slate-100{background:#f1f5f9!important}.bg-blue-50{background:#eff6ff!important}.bg-emerald-50{background:#ecfdf5!important}.bg-amber-50{background:#fffbeb!important}.bg-rose-50{background:#fff1f2!important}
                    .text-slate-900{color:#0f172a}.text-slate-800{color:#1e293b}.text-slate-700{color:#334155}.text-slate-600{color:#475569}.text-slate-500{color:#64748b}.text-slate-400{color:#94a3b8}.text-teal-700{color:#0f766e}.text-teal-600{color:#0d9488}.text-blue-600{color:#2563eb}.text-blue-700{color:#1d4ed8}.text-emerald-700{color:#047857}.text-red-600,.text-rose-600{color:#dc2626}.text-orange-600{color:#ea580c}.text-amber-700{color:#b45309}
                    .text-xs{font-size:11px}.text-sm{font-size:12px}.text-lg{font-size:18px}.text-xl{font-size:20px}.text-2xl{font-size:24px}.text-3xl{font-size:30px}.text-4xl{font-size:36px}
                    .shadow,.shadow-sm,.shadow-lg{box-shadow:none!important}.truncate{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.whitespace-pre-wrap{white-space:pre-wrap}.dir-ltr{direction:ltr}
                    .modern-print-footer { position:fixed; bottom:0; left:0; right:0; text-align:center; font-size:9px; color:#94a3b8; border-top:1px solid #e2e8f0; padding-top:4px; }
                    @media print { .no-print{display:none!important} body{print-color-adjust:exact!important} }
                `;
            }

            function hasPrintableContent(html) {
                const clean = String(html || '').replace(/<[^>]*>/g, '').replace(/&nbsp;/g, ' ').trim();
                return clean.length > 0;
            }

            function printHtmlDocument(contentHtml, options = {}) {
                const type = options.type || 'a4';
                const title = options.title || (type === 'thermal' ? 'إيصال' : 'مستند طباعة');
                if(!hasPrintableContent(contentHtml)) { showToast('لا توجد بيانات للطباعة. اعرض المستند أولاً ثم اطبع.', 'error'); return; }
                const iframe = document.createElement('iframe');
                iframe.setAttribute('title', 'print-frame');
                iframe.style.position = 'fixed';
                iframe.style.left = '-9999px';
                iframe.style.top = '0';
                iframe.style.width = '0';
                iframe.style.height = '0';
                iframe.style.border = '0';
                document.body.appendChild(iframe);
                const doc = iframe.contentWindow.document;
                const wrapped = type === 'thermal' ? `<div class="print-shell">${contentHtml}</div>` : `<div class="print-shell">${contentHtml}</div>`;
                doc.open();
                doc.write(`<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><title>${title}</title><style>${printableCss(type)}</style></head><body>${wrapped}</body></html>`);
                doc.close();
                const doPrint = () => {
                    try {
                        iframe.contentWindow.focus();
                        iframe.contentWindow.print();
                    } finally {
                        setTimeout(() => { try { iframe.remove(); } catch(e) {} }, 2500);
                    }
                };
                if(iframe.contentWindow.document.readyState === 'complete') setTimeout(doPrint, 250);
                else iframe.onload = () => setTimeout(doPrint, 250);
            }

            function printA4(containerId) {
                const el = document.getElementById(containerId);
                if(!el) { showToast('عنصر الطباعة غير موجود', 'error'); return; }
                const html = el.innerHTML || '';
                printHtmlDocument(html, {type:'a4', title:'طباعة A4'});
            }
            
            function printThermal() {
                const el = document.getElementById('thermalReceiptContainer');
                if(!el) { showToast('الإيصال غير جاهز للطباعة', 'error'); return; }
                const html = `<div class="thermal-receipt">${el.innerHTML || ''}</div>`;
                printHtmlDocument(html, {type:'thermal', title:'إيصال حراري'});
            }

            function printZReport() {
                const el = document.getElementById('zReportContent')?.querySelector('.thermal-receipt');
                if(!el) { showToast('تقرير الوردية غير جاهز للطباعة', 'error'); return; }
                const html = `<div class="thermal-receipt">${el.innerHTML || ''}</div>`;
                printHtmlDocument(html, {type:'thermal', title:'تقرير الوردية'});
            }

            function printInvoiceA4() {
                if(!window.currentInvoiceData) return;
                const data = window.currentInvoiceData;
                const items = window.currentInvoiceItems;
                
                let itemsHtml = '';
                items.forEach((item, index) => { 
                    itemsHtml += `<tr class="border-b border-slate-300">
                        <td class="p-2 w-10 text-center border-l border-slate-300">${index + 1}</td>
                        <td class="p-2 font-bold border-l border-slate-300">${item.name}</td>
                        <td class="p-2 w-16 text-center font-mono border-l border-slate-300">${item.quantity}</td>
                        <td class="p-2 w-24 text-center font-mono border-l border-slate-300">${item.price.toFixed(2)}</td>
                        <td class="p-2 w-24 text-center font-bold font-mono bg-slate-50">${(item.price * item.quantity).toFixed(2)}</td>
                    </tr>`; 
                });
                
                const html = `
                <div class="a4-paper w-full bg-white text-slate-900">
                    <div class="flex justify-between items-start mb-6 border-b-2 border-slate-800 pb-4">
                        <div class="flex gap-4 items-center w-2/3">
                            <div class="w-16 h-16 bg-slate-100 rounded-xl flex items-center justify-center border-2 border-slate-800 text-slate-800 shrink-0"><i data-lucide="flower-2" class="w-8 h-8"></i></div>
                            <div>
                                <h1 class="text-3xl font-black text-slate-800 mb-1">${data.company}</h1>
                                <p class="text-slate-500 font-bold text-sm">${data.header}</p>

                            </div>
                        </div>
                        <div class="w-1/3 bg-slate-50 p-3 rounded-lg border border-slate-200" style="text-align: left; direction: ltr;">
                            <div dir="rtl">
                                <h2 class="text-xl font-black text-teal-600 mb-1">فاتورة مبيعات</h2>
                                <h3 class="text-xs font-bold text-slate-500 mb-2">Sales Invoice</h3>
                                <p class="font-bold text-slate-700 text-xs">رقم الفاتورة: <span class="font-mono text-sm">${data.invoice_number || data.uuid}</span></p>
                                <p class="text-slate-600 text-xs mt-1">التاريخ: <span class="font-mono">${new Date(data.timestamp+'Z').toLocaleString('ar-SA')}</span></p>
                            </div>
                        </div>
                    </div>
                    
                    <div class="mb-6 grid grid-cols-3 gap-4">
                        <div class="bg-slate-50 p-3 rounded-lg border border-slate-200 text-center shadow-sm">
                            <span class="text-slate-500 text-[10px] font-bold block mb-1">العميل / Customer</span>
                            <span class="font-black text-sm text-slate-800 truncate block">${document.getElementById('currentCustomerName').innerText}</span>
                        </div>
                        <div class="bg-slate-50 p-3 rounded-lg border border-slate-200 text-center shadow-sm">
                            <span class="text-slate-500 text-[10px] font-bold block mb-1">البائع / Cashier</span>
                            <span class="font-bold text-sm text-slate-800 truncate block">${data.cashier_name}</span>
                        </div>
                        <div class="bg-slate-50 p-3 rounded-lg border border-slate-200 text-center shadow-sm">
                            <span class="text-slate-500 text-[10px] font-bold block mb-1">طريقة الدفع / Payment</span>
                            <span class="font-bold text-sm text-slate-800">${paymentMethodLabel(confirmPaymentMethod)}</span>
                        </div>
                    </div>

                    <table class="w-full text-sm border-collapse border border-slate-300 mb-6 rounded-xl overflow-hidden shadow-sm">
                        <thead class="bg-slate-800 text-white text-center">
                            <tr>
                                <th class="p-2 w-10 border border-slate-700">#</th>
                                <th class="p-2 border border-slate-700 text-right">وصف الصنف<br><span class="text-[9px] font-normal text-slate-400">Description</span></th>
                                <th class="p-2 w-16 border border-slate-700">الكمية<br><span class="text-[9px] font-normal text-slate-400">Qty</span></th>
                                <th class="p-2 w-24 border border-slate-700">سعر الوحدة<br><span class="text-[9px] font-normal text-slate-400">Unit Price</span></th>
                                <th class="p-2 w-24 border border-slate-700">الإجمالي<br><span class="text-[9px] font-normal text-slate-400">Total</span></th>
                            </tr>
                        </thead>
                        <tbody>${itemsHtml}</tbody>
                    </table>
                    
                    <div class="flex justify-end items-start mt-4">
                        <div class="w-[350px]">
                            <div class="bg-slate-50 rounded-xl border border-slate-200 p-4 shadow-sm">
                                <div class="flex justify-between mb-2 text-slate-600 text-sm font-bold"><span>المجموع الفرعي:</span><span class="font-mono">${data.subtotal.toFixed(2)}</span></div>
                                ${data.discount > 0 ? `<div class="flex justify-between mb-2 text-orange-600 font-bold text-sm"><span>الخصم المالي:</span><span class="font-mono">-${data.discount.toFixed(2)}</span></div>` : ''}

                                <div class="flex justify-between text-xl font-black text-teal-700"><span>الإجمالي الكلي:</span><span class="font-mono">${data.total_amount.toFixed(2)} <span class="text-xs font-bold text-teal-600">SAR</span></span></div>
                            </div>
                        </div>
                    </div>
                    
                    <div class="mt-6 text-center text-slate-500 text-sm border-t border-slate-200 pt-3 font-bold flex flex-col items-center gap-1">
                        <p>${data.footer}</p>
                        <p class="text-[10px] text-slate-400 font-normal">تم إصدار هذه الفاتورة إلكترونياً من خلال نظام إدارة الموارد ونقاط البيع.</p>
                    </div>
                </div>`;
                
                const container = document.getElementById('invoiceA4Container');
                container.innerHTML = html;
                lucide.createIcons({ root: container });
                setTimeout(() => { printA4('invoiceA4Container'); }, 100);
            }

            async function executeCheckout() {
                if (currentShiftState !== 'Open') { showToast('الوردية مغلقة!', 'error'); openShiftModal(); return; }
                const validCart = cart.filter(i => i.quantity > 0);
                if(validCart.length === 0) { showToast('السلة فارغة', 'error'); return; }
                if(confirmPaymentMethod === 'Credit' && !currentCustomerId) { showToast('البيع الآجل يتطلب اختيار عميل أولاً', 'error'); openCustomerModal(); return; }
                const btn = document.getElementById('executeConfirmBtn');
                const originalHtml = btn ? btn.innerHTML : '';
                if(btn) { btn.innerHTML = '<i data-lucide="loader-2" class="w-6 h-6 animate-spin"></i>'; btn.disabled = true; }
                try {
                    const payload = { items: validCart.map(i=>({ product_id: i.product_id, quantity: parseFloat(i.quantity), price: i.price })), payment_method: confirmPaymentMethod, discount_amount: globalDiscountAmount, customer_id: currentCustomerId, paid_amount: confirmPaymentMethod === 'Credit' ? 0 : null };
                    const res = await fetch('/api/pos/checkout', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); 
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail || data.message || 'فشل تأكيد الدفع');
                    
                    window.currentInvoiceData = data;
                    window.currentInvoiceItems = [...validCart];

                    document.getElementById('rCompany').innerText = data.company; document.getElementById('rHeader').innerText = data.header; document.getElementById('rUUID').innerText = data.invoice_number || data.uuid; document.getElementById('rDate').innerText = new Date(data.timestamp+'Z').toLocaleString('ar-SA'); document.getElementById('rCashier').innerText = data.cashier_name || cashierName; document.getElementById('rFooter').innerText = data.footer;
                    let itemsHtml = ''; validCart.forEach(i => { itemsHtml += `<tr><td class="pb-1 text-right truncate max-w-[100px]">${i.name}</td><td class="text-center font-mono">${i.quantity}</td><td class="text-right font-mono">${i.price.toFixed(2)}</td><td class="text-right font-mono">${(i.price * i.quantity).toFixed(2)}</td></tr>`; });
                    
                    document.getElementById('rItems').innerHTML = itemsHtml; 
                    
                    let subHtml = `<span>المجموع الفرعي:</span><span class="font-mono">${data.subtotal.toFixed(2)}</span>`;
                    if (data.discount > 0) subHtml += `<br><span class="text-orange-600">الخصم المالي:</span><span class="text-orange-600 font-mono">-${data.discount.toFixed(2)}</span>`;
                    
                    document.getElementById('rSubTot').innerHTML = subHtml; 
                    document.getElementById('rTot').innerText = data.total_amount.toFixed(2);                    
                    closeCheckoutConfirm(); document.getElementById('receiptModal').classList.remove('hidden'); setTimeout(() => document.getElementById('receiptContent').classList.remove('scale-95'), 50); 
                    
                    if(typeof selectCustomer === 'function') selectCustomer(null, 'عميل نقدي'); 
                } catch(e) { showToast(e.message || 'حدث خطأ أثناء تأكيد الدفع', 'error'); } finally { if(btn) { btn.innerHTML = originalHtml; btn.disabled = false; } lucide.createIcons(); }
            }
            function closeReceipt() { document.getElementById('receiptContent').classList.add('scale-95'); setTimeout(() => { document.getElementById('receiptModal').classList.add('hidden'); clearCart(); fetchProducts(); }, 200); }

            async function holdCurrentOrder() {
                const validCart = cart.filter(i => i.quantity > 0); if(validCart.length === 0) return;
                const total = document.getElementById('grandTotal').innerText;
                const payload = { customer_id: currentCustomerId, customer_name: document.getElementById('currentCustomerName').innerText, total_amount: parseFloat(total), items: validCart.map(i=>({ product_id: i.product_id, quantity: i.quantity, price: i.price, name: i.name, cost_price: i.cost_price })) };
                try {
                    const res = await fetch('/api/pos/quotations', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
                    if(res.ok) { showToast('تم حفظ عرض السعر بنجاح', 'info'); clearCart(); selectCustomer(null, 'عميل نقدي'); }
                } catch(e) {}
            }
            
            async function fetchQuotations() {
                try {
                    const res = await fetch('/api/pos/quotations'); const data = await res.json();
                    let html = ''; if(data.length === 0) html = `<tr><td colspan="5" class="text-center p-8 text-slate-400">لا توجد عروض أسعار معلقة</td></tr>`;
                    data.forEach(q => { 
                        html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-mono font-bold text-slate-800">${q.uuid}</td><td class="p-4 text-xs font-mono text-slate-500">${new Date(q.timestamp+'Z').toLocaleString('ar-SA')}</td><td class="p-4 font-bold">${q.customer_name}</td><td class="p-4 font-mono font-black text-teal-600">${q.total_amount.toFixed(2)}</td><td class="p-4 text-center">
                        <button onclick='printQuotation(${JSON.stringify(q)})' class="text-slate-500 hover:text-slate-800 mr-2" title="طباعة A4"><i data-lucide="printer" class="w-4 h-4"></i></button>
                        <button onclick='resumeQuotation(${JSON.stringify(q)})' class="bg-teal-50 text-teal-600 hover:bg-teal-100 px-3 py-1.5 rounded font-bold text-xs mx-2">تحويل لفاتورة</button>
                        <button onclick="deleteQuotation(${q.id})" class="text-red-400 hover:text-red-600"><i data-lucide="trash-2" class="w-4 h-4"></i></button></td></tr>`; 
                    });
                    document.getElementById('quotationsTableBody').innerHTML = html; lucide.createIcons();
                } catch(e) {}
            }
            function resumeQuotation(q) {
                clearCart(); q.items.forEach(item => { cart.push({ product_id: item.product_id, name: item.name, quantity: item.quantity, price: item.price, original_price: item.price, cost_price: item.cost_price, is_taxable: false }); });
                selectCustomer(null, q.customer_name); renderCart(); openApp('pos'); deleteQuotation(q.id);
            }
            async function deleteQuotation(id) { try { await fetch(`/api/pos/quotations/${id}`, { method: 'DELETE' }); fetchQuotations(); } catch(e) {} }

            function printQuotation(q) {
                let itemsHtml = '';
                q.items.forEach((item, index) => { 
                    itemsHtml += `<tr class="border-b border-slate-300"><td class="p-3 text-center border-l border-slate-300 w-12">${index + 1}</td><td class="p-3 font-bold border-l border-slate-300">${item.name}</td><td class="p-3 text-center font-mono border-l border-slate-300 w-20">${item.quantity}</td><td class="p-3 text-center font-mono border-l border-slate-300 w-28">${item.price.toFixed(2)}</td><td class="p-3 text-center font-bold font-mono text-slate-800 w-28 bg-slate-50">${(item.price * item.quantity).toFixed(2)}</td></tr>`; 
                });
                const company = document.getElementById('set_company').value || 'بوتيك الورد';
                const html = `
                <div class="a4-paper w-full bg-white text-slate-900">
                    <div class="flex justify-between items-start mb-8 border-b-2 border-slate-800 pb-6">
                        <div class="flex gap-4 items-center">
                            <div class="w-20 h-20 bg-slate-100 rounded-2xl flex items-center justify-center border-2 border-slate-800 text-slate-800"><i data-lucide="file-text" class="w-10 h-10"></i></div>
                            <div>
                                <h1 class="text-4xl font-black text-slate-800 mb-2">${company}</h1>
                            </div>
                        </div>
                        <div class="text-left bg-slate-50 p-4 rounded-xl border border-slate-200" style="direction:ltr;">
                            <div dir="rtl">
                                <h2 class="text-2xl font-black text-blue-600 mb-2">عرض سعر</h2>
                                <h3 class="text-sm font-bold text-slate-500 mb-2">Quotation</h3>
                                <p class="font-bold text-slate-700 text-sm">رقم العرض: <span class="font-mono text-base">${q.uuid}</span></p>
                                <p class="text-slate-600 text-sm mt-1">التاريخ: <span class="font-mono">${new Date(q.timestamp+'Z').toLocaleDateString('ar-SA')}</span></p>
                            </div>
                        </div>
                    </div>
                    
                    <div class="mb-6 bg-slate-50 p-4 rounded-xl border border-slate-200 inline-block min-w-[300px] shadow-sm">
                        <span class="text-slate-500 text-xs font-bold block mb-1">السادة / Customer</span>
                        <span class="font-black text-xl text-slate-800">${q.customer_name}</span> المحترمين
                    </div>

                    <table class="w-full text-sm border-collapse border border-slate-300 mb-8 rounded-xl overflow-hidden shadow-sm">
                        <thead class="bg-slate-800 text-white text-center">
                            <tr>
                                <th class="p-3 w-12 border border-slate-700">#</th>
                                <th class="p-3 border border-slate-700 text-right">البيان<br><span class="text-[10px] font-normal text-slate-400">Description</span></th>
                                <th class="p-3 w-20 border border-slate-700">الكمية<br><span class="text-[10px] font-normal text-slate-400">Qty</span></th>
                                <th class="p-3 w-28 border border-slate-700">سعر الوحدة<br><span class="text-[10px] font-normal text-slate-400">Unit Price</span></th>
                                <th class="p-3 w-28 border border-slate-700">الإجمالي<br><span class="text-[10px] font-normal text-slate-400">Total</span></th>
                            </tr>
                        </thead>
                        <tbody>${itemsHtml}</tbody>
                    </table>
                    
                    <div class="flex justify-end">
                        <div class="w-[350px]">
                            <div class="bg-blue-50 rounded-xl border border-blue-200 p-5 shadow-sm">
                                <div class="flex justify-between text-2xl font-black text-blue-800"><span>الإجمالي المطلوب:</span><span class="font-mono">${q.total_amount.toFixed(2)} <span class="text-sm font-bold text-blue-600">SAR</span></span></div>
                            </div>
                        </div>
                    </div>

                    <div class="mt-20 flex justify-between text-slate-800 font-bold px-10">
                        <div class="text-center w-48"><p class="mb-10 text-slate-500">توقيع البائع</p><div class="border-b-2 border-slate-400"></div></div>
                        <div class="text-center w-48"><p class="mb-10 text-slate-500">توقيع ومصادقة العميل</p><div class="border-b-2 border-slate-400"></div></div>
                    </div>
                </div>`;
                
                const container = document.getElementById('quotationA4Container');
                container.innerHTML = html;
                lucide.createIcons({ root: container });
                printA4('quotationA4Container');
            }

            async function checkShiftStatus() {
                try {
                    const res = await fetch('/api/pos/shift/status'); const data = await res.json(); const badge = document.getElementById('shiftStatusBadge');
                    if(data.status === 'Open') { currentShiftState = 'Open'; currentShiftId = data.id; currentShiftData = data; badge.className = 'cursor-pointer bg-emerald-50 text-emerald-700 font-bold px-3 py-1.5 rounded-lg flex items-center gap-1.5 border border-emerald-200'; badge.innerHTML = '<i data-lucide="unlock" class="w-4 h-4"></i> الوردية مفتوحة'; } else { currentShiftState = 'Closed'; currentShiftId = null; currentShiftData = null; badge.className = 'cursor-pointer bg-red-50 text-red-600 font-bold px-3 py-1.5 rounded-lg flex items-center gap-1.5 border border-red-200'; badge.innerHTML = '<i data-lucide="lock" class="w-4 h-4"></i> الوردية مغلقة'; }
                    lucide.createIcons();
                } catch(e) {}
            }
            async function openShiftModal() { await checkShiftStatus(); document.getElementById('shiftModal').classList.remove('hidden'); setTimeout(() => document.getElementById('shiftContent').classList.remove('scale-95'), 50); if(currentShiftState === 'Closed') { document.getElementById('shiftOpenView').classList.remove('hidden'); document.getElementById('shiftCloseView').classList.add('hidden'); } else { document.getElementById('shiftOpenView').classList.add('hidden'); document.getElementById('shiftCloseView').classList.remove('hidden'); document.getElementById('shiftExpectedCash').innerText = currentShiftData.expected_cash.toFixed(2); document.getElementById('actualCashInput').value = currentShiftData.expected_cash.toFixed(2); } }
            function closeShiftModal() { document.getElementById('shiftContent').classList.add('scale-95'); setTimeout(() => document.getElementById('shiftModal').classList.add('hidden'), 200); }
            async function openShift() { const btn = document.getElementById('btnOpenShift'); btn.disabled = true; try { const res = await fetch('/api/pos/shift/open', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({cashier_name: cashierName}) }); if(res.ok) { showToast('تم فتح الوردية'); await checkShiftStatus(); closeShiftModal(); } } catch(e) {} finally { btn.disabled = false; } }
            async function submitExpense() { const amount = parseFloat(document.getElementById('expAmount').value); const reason = document.getElementById('expReason').value.trim(); if(!amount || !reason) return; try { const res = await fetch('/api/pos/shift/expense', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({amount, reason}) }); if(res.ok) { showToast('تم تسجيل المصروف'); document.getElementById('expAmount').value=''; document.getElementById('expReason').value=''; await checkShiftStatus(); document.getElementById('shiftExpectedCash').innerText = currentShiftData.expected_cash.toFixed(2); document.getElementById('actualCashInput').value = currentShiftData.expected_cash.toFixed(2); } } catch(e) {} }
            async function closeShift() {
                const actualCash = parseFloat(document.getElementById('actualCashInput').value) || 0; const btn = document.getElementById('btnCloseShift'); btn.disabled = true;
                try {
                    const res = await fetch('/api/pos/shift/close', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({actual_cash: actualCash}) }); const data = await res.json(); if(!res.ok) throw new Error("فشل");
                    document.getElementById('zCompanyName').innerText = data.company; 
                    document.getElementById('zReportData').innerHTML = `<div class="flex justify-between"><span>الفتح:</span><span>${new Date(data.start_time+'Z').toLocaleString('ar-SA')}</span></div><div class="flex justify-between"><span>الإغلاق:</span><span>${new Date(data.end_time+'Z').toLocaleString('ar-SA')}</span></div><div class="thermal-dashed"></div><div class="flex justify-between font-bold"><span>مبيعات نقدي:</span><span>${data.cash_sales.toFixed(2)}</span></div><div class="flex justify-between font-bold"><span>مبيعات مدى:</span><span>${data.mada_sales.toFixed(2)}</span></div><div class="flex justify-between text-red-600"><span>مرتجعات نقدي:</span><span>${data.cash_returns.toFixed(2)}</span></div><div class="flex justify-between text-orange-600"><span>مصروفات الدرج:</span><span>${data.expenses.toFixed(2)}</span></div><div class="thermal-dashed"></div><div class="flex justify-between"><span>المتوقع:</span><span>${data.expected_cash.toFixed(2)}</span></div><div class="flex justify-between"><span>الفعلي:</span><span>${data.actual_cash.toFixed(2)}</span></div>`;
                    closeShiftModal(); document.getElementById('zReportModal').classList.remove('hidden'); setTimeout(() => document.getElementById('zReportContent').classList.remove('scale-95'), 50); await checkShiftStatus();
                } catch(e) { showToast(e.message, 'error'); } finally { btn.disabled = false; }
            }
            function closeZReport() { document.getElementById('zReportContent').classList.add('scale-95'); setTimeout(() => document.getElementById('zReportModal').classList.add('hidden'), 200); }

            let currentReturnInvoice = null;
            function openReturnModal() { 
                if (currentShiftState !== 'Open') { showToast('الوردية مغلقة!', 'error'); return; } 
                document.getElementById('returnModal').classList.remove('hidden'); setTimeout(() => document.getElementById('returnContent').classList.remove('scale-95'), 50); 
                document.getElementById('returnSearchBox').value = ''; document.getElementById('returnInvoiceDetails').classList.add('hidden'); 
                document.getElementById('returnEmptyState').classList.remove('hidden'); document.getElementById('executeReturnBtn').disabled = true; 
                document.getElementById('returnCalcTotal').innerText = '0.00'; 
            }
            function closeReturnModal() { document.getElementById('returnContent').classList.add('scale-95'); setTimeout(() => document.getElementById('returnModal').classList.add('hidden'), 200); }
            
            async function searchInvoiceForReturn() { 
                const q = document.getElementById('returnSearchBox').value.trim();
                if(!q) { showToast('أدخل رقم الفاتورة أولاً', 'error'); return; }
                if(!/^[0-9]+$/.test(q)) { showToast('البحث يقبل رقم الفاتورة المتسلسل فقط، وليس UUID', 'error'); return; }

                const tbody = document.getElementById('returnItemsBody');
                tbody.innerHTML = `<tr><td colspan="7" class="p-8 text-center text-slate-400 font-bold"><i data-lucide="loader-2" class="w-6 h-6 animate-spin mx-auto mb-2"></i> جاري جلب بنود الفاتورة...</td></tr>`;
                lucide.createIcons({ root: tbody });
                document.getElementById('returnEmptyState').classList.add('hidden');
                document.getElementById('returnInvoiceDetails').classList.add('hidden');
                document.getElementById('executeReturnBtn').disabled = true;
                document.getElementById('executeReturnBtn').classList.add('opacity-50', 'cursor-not-allowed');
                currentReturnInvoice = null;

                try { 
                    const res = await fetch(`/api/pos/returns/search?q=${encodeURIComponent(q)}`); 
                    const data = await res.json(); 
                    if(!res.ok) throw new Error(data.detail || 'تعذر جلب الفاتورة'); 

                    currentReturnInvoice = data; 
                    document.getElementById('retInvUUID').innerText = data.invoice_number || '-'; 
                    document.getElementById('retInvDate').innerText = data.timestamp ? new Date(data.timestamp+'Z').toLocaleString('ar-SA') : '-'; 
                    document.getElementById('retInvCustomer').innerText = data.customer_name || 'عميل نقدي';
                    document.getElementById('retInvCashier').innerText = data.cashier_name || '-';
                    document.getElementById('retInvTotal').innerText = Number(data.total_amount || 0).toFixed(2); 
                    document.getElementById('retInvDiscount').innerText = Number(data.discount_amount || 0).toFixed(2);
                    document.getElementById('retInvNet').innerText = Number(data.net_invoice || data.total_amount || 0).toFixed(2);
                    document.getElementById('retInvMethod').innerText = data.payment_method_label || paymentMethodLabel(data.payment_method); 

                    if(!Array.isArray(data.items) || data.items.length === 0) {
                        tbody.innerHTML = `<tr><td colspan="7" class="p-8 text-center text-rose-600 font-bold bg-rose-50">هذه الفاتورة موجودة لكن لا توجد بنود محفوظة داخلها. لا يمكن إنشاء مرتجع محاسبي بدون بنود الفاتورة. احذف الفاتورة التجريبية غير المكتملة أو أنشئ فاتورة بيع جديدة.</td></tr>`;
                        document.getElementById('returnInvoiceDetails').classList.remove('hidden');
                        document.getElementById('returnCalcTotal').innerText = '0.00';
                        return;
                    }

                    let html = ''; 
                    data.items.forEach((item, index) => {
                        const remaining = Number(item.remaining_quantity || 0);
                        const sold = Number(item.sold_quantity || item.quantity || 0);
                        const returned = Number(item.returned_quantity || 0);
                        const price = Number(item.price_at_sale || 0);
                        const lineValue = Number(item.line_value || (sold * price));
                        const disabled = remaining <= 0 ? 'disabled' : '';
                        html += `<tr class="border-b hover:bg-slate-50"><td class="p-3 font-bold">${item.product_name || 'صنف غير معروف'}</td><td class="p-3 text-center font-mono">${sold}</td><td class="p-3 text-center text-rose-600 font-bold font-mono">${returned}</td><td class="p-3 text-center text-emerald-700 font-black font-mono">${remaining}</td><td class="p-3 text-center font-mono">${price.toFixed(2)}</td><td class="p-3 text-center font-mono font-bold">${lineValue.toFixed(2)}</td><td class="p-3 text-center"><input type="number" id="retQty_${index}" max="${remaining}" min="0" value="0" step="0.01" ${disabled} oninput="calcReturnTotal()" class="w-24 border border-slate-300 rounded-lg p-2 text-center font-bold focus:border-rose-500 focus:outline-none disabled:bg-slate-100 disabled:text-slate-400"></td></tr>`;
                    }); 
                    tbody.innerHTML = html; 
                    document.getElementById('returnInvoiceDetails').classList.remove('hidden'); 
                    calcReturnTotal(); 
                } catch(e) { 
                    currentReturnInvoice = null;
                    document.getElementById('returnInvoiceDetails').classList.add('hidden');
                    document.getElementById('returnEmptyState').classList.remove('hidden'); 
                    showToast(e.message || 'لم يتم العثور على الفاتورة. تأكد من الرقم.', 'error'); 
                } 
            }
            
            function calcReturnTotal() { 
                if(!currentReturnInvoice || !Array.isArray(currentReturnInvoice.items)) return; 
                let total = 0; let hasItems = false; 
                currentReturnInvoice.items.forEach((item, index) => { 
                    const input = document.getElementById(`retQty_${index}`); if(!input) return;
                    let qty = parseFloat(input.value) || 0; 
                    const remaining = Number(item.remaining_quantity || 0);
                    const price = Number(item.price_at_sale || 0);
                    if(qty > remaining) { qty = remaining; input.value = qty; } 
                    if(qty < 0) { qty = 0; input.value = 0; } 
                    if(qty > 0) hasItems = true; 
                    total += qty * price; 
                }); 
                const net = total * (1 - Number(currentReturnInvoice.discount_ratio || 0)); document.getElementById('returnCalcTotal').innerText = net.toFixed(2); 
                const btn = document.getElementById('executeReturnBtn'); 
                if(hasItems) { btn.disabled = false; btn.classList.remove('opacity-50', 'cursor-not-allowed'); } 
                else { btn.disabled = true; btn.classList.add('opacity-50', 'cursor-not-allowed'); } 
            }
            
            async function executeReturn() { 
                if(!currentReturnInvoice || !Array.isArray(currentReturnInvoice.items) || currentReturnInvoice.items.length === 0) { showToast('لا توجد بنود صالحة للإرجاع', 'error'); return; }
                const btn = document.getElementById('executeReturnBtn'); btn.disabled = true; btn.innerHTML = '<i data-lucide="loader-2" class="w-5 h-5 animate-spin"></i>';
                const payload = { invoice_number: currentReturnInvoice.invoice_number, items: [] }; 
                currentReturnInvoice.items.forEach((item, index) => { 
                    const input = document.getElementById(`retQty_${index}`); if(!input) return;
                    const qty = parseFloat(input.value) || 0; 
                    if(qty > 0) payload.items.push({ invoice_item_id: item.invoice_item_id, product_id: item.product_id, quantity: qty, price: item.price_at_sale }); 
                });
                if(payload.items.length === 0) { showToast('حدد كمية مرتجعة أولاً', 'error'); btn.disabled = false; btn.innerHTML = '<i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد الإرجاع'; lucide.createIcons(); return; } 
                try { 
                    const res = await fetch('/api/pos/returns/execute', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); 
                    const data = await res.json(); 
                    if(!res.ok) throw new Error(data.detail); 
                    showToast(`تم إرجاع عدد (${data.returned_items_count}) صنف بإجمالي مسترد (${data.total_returned.toFixed(2)} ريال) بنجاح`, 'success'); 
                    closeReturnModal(); fetchProducts(); fetchReturnHistory();
                } catch(e) { showToast(e.message, 'error'); btn.disabled = false; btn.innerHTML = '<i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد الإرجاع'; lucide.createIcons();} 
            }

            function openReturnHistoryModal() { document.getElementById('returnHistoryModal').classList.remove('hidden'); setTimeout(() => document.getElementById('returnHistoryContent').classList.remove('scale-95'), 50); fetchReturnHistory(); }
            function closeReturnHistoryModal() { document.getElementById('returnHistoryContent').classList.add('scale-95'); setTimeout(() => document.getElementById('returnHistoryModal').classList.add('hidden'), 200); }
            async function fetchReturnHistory() {
                const tbody = document.getElementById('returnHistoryBody'); if(!tbody) return;
                tbody.innerHTML = `<tr><td colspan="11" class="p-8 text-center text-slate-400 font-bold"><i data-lucide="loader-2" class="w-6 h-6 animate-spin mx-auto"></i></td></tr>`; lucide.createIcons();
                const q = document.getElementById('returnHistorySearch')?.value || '';
                const start = document.getElementById('returnHistoryStart')?.value || '';
                const end = document.getElementById('returnHistoryEnd')?.value || '';
                try {
                    const res = await fetch(`/api/pos/returns/history?q=${encodeURIComponent(q)}&start_date=${start}&end_date=${end}&page_size=100`);
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail);
                    if(!data.items.length) { tbody.innerHTML = `<tr><td colspan="11" class="p-8 text-center text-slate-400 font-bold">لا توجد مرتجعات</td></tr>`; return; }
                    tbody.innerHTML = data.items.map(r => `<tr class="hover:bg-slate-50"><td class="p-3 font-mono font-black text-rose-600">${r.return_number}</td><td class="p-3 font-mono font-bold">${r.invoice_number || '-'}</td><td class="p-3 text-xs font-mono text-slate-500">${new Date(r.timestamp+'Z').toLocaleString('ar-SA')}</td><td class="p-3 text-center">${r.items_count}</td><td class="p-3 text-center font-bold">${r.total_quantity}</td><td class="p-3 text-center font-mono font-black text-rose-600">${r.total_returned.toFixed(2)}</td><td class="p-3 font-bold">${r.customer}</td><td class="p-3">${r.cashier}</td><td class="p-3"><span class="bg-slate-100 px-2 py-1 rounded text-xs font-bold">${r.payment_method_label}</span></td><td class="p-3 text-center"><button onclick="printReturnReceipt(${r.return_number})" class="bg-blue-50 text-blue-600 p-2 rounded-lg hover:bg-blue-100"><i data-lucide="printer" class="w-4 h-4"></i></button></td></tr>`).join('');
                    lucide.createIcons();
                } catch(e) { tbody.innerHTML = `<tr><td colspan="11" class="p-8 text-center text-red-500 font-bold">${e.message}</td></tr>`; }
            }
            async function printReturnReceipt(returnNumber) {
                try {
                    const res = await fetch(`/api/pos/returns/${returnNumber}`); const r = await res.json(); if(!res.ok) throw new Error(r.detail);
                    const rows = r.items.map((i, idx) => `<tr><td class="p-2 border">${idx+1}</td><td class="p-2 border">${i.product_name}</td><td class="p-2 border text-center">${i.quantity}</td><td class="p-2 border text-center">${i.price_at_sale.toFixed(2)}</td><td class="p-2 border text-center">${i.line_total.toFixed(2)}</td></tr>`).join('');
                    document.getElementById('invoiceA4Container').innerHTML = `<div class="a4-paper"><h1 class="text-2xl font-black text-rose-700 mb-2">سند مرتجع مبيعات</h1><div class="grid grid-cols-2 gap-3 text-sm mb-5"><div>رقم المرتجع: <b class="font-mono">${r.return_number}</b></div><div>رقم الفاتورة: <b class="font-mono">${r.invoice_number}</b></div><div>التاريخ: ${new Date(r.timestamp+'Z').toLocaleString('ar-SA')}</div><div>العميل: ${r.customer}</div><div>الكاشير: ${r.cashier}</div><div>طريقة الدفع: ${r.payment_method_label}</div></div><table class="w-full border border-slate-300 text-sm"><thead class="bg-slate-100"><tr><th class="p-2 border">#</th><th class="p-2 border">الصنف</th><th class="p-2 border">الكمية</th><th class="p-2 border">السعر</th><th class="p-2 border">الإجمالي</th></tr></thead><tbody>${rows}</tbody></table><div class="mt-6 w-80 mr-auto bg-slate-50 border rounded-xl p-4"><div class="flex justify-between text-xl font-black text-rose-700 mt-2"><span>إجمالي المرتجع</span><b>${r.total_returned.toFixed(2)}</b></div></div></div>`;
                    printA4('invoiceA4Container');
                } catch(e) { showToast(e.message, 'error'); }
            }

            let managerSearchTimeout;
            function handleManagerProductSearch(event) { clearTimeout(managerSearchTimeout); managerSearchTimeout = setTimeout(() => fetchManagerProducts(event.target.value.trim()), 400); }
            async function fetchManagerProducts(query = null) {
                const tbody = document.getElementById('managerProductsBody');
                const searchInput = document.getElementById('managerProductSearch');
                const statusSelect = document.getElementById('managerProductStatus');
                const finalQuery = query !== null ? query : (searchInput ? searchInput.value.trim() : '');
                const status = statusSelect ? statusSelect.value : 'active';
                tbody.innerHTML = `<tr><td colspan="8" class="text-center p-8"><i data-lucide="loader-2" class="w-8 h-8 animate-spin mx-auto text-teal-600"></i></td></tr>`;
                lucide.createIcons();
                try {
                    const res = await fetch(`/api/pos/search?q=${encodeURIComponent(finalQuery)}&limit=500&status=${encodeURIComponent(status)}`);
                    const data = await res.json();
                    managerProductsList = data.products || [];
                    let html = '';
                    if (managerProductsList.length === 0) html = `<tr><td colspan="8" class="text-center p-8 text-slate-500 font-bold">لا يوجد أصناف</td></tr>`;
                    else {
                        managerProductsList.forEach(p => {
                            const margin = p.price > 0 ? ((p.price - p.cost_price) / p.price * 100).toFixed(1) : 0;
                            const marginColor = margin > 50 ? 'text-emerald-600' : margin > 20 ? 'text-orange-500' : 'text-red-500';
                            const statusBadge = p.is_active ? `<span class="bg-emerald-100 text-emerald-700 px-2 py-1 rounded text-xs font-black">ظاهر</span>` : `<span class="bg-slate-200 text-slate-500 px-2 py-1 rounded text-xs font-black">مخفي</span>`;
                            const rowClass = p.is_active ? 'hover:bg-slate-50' : 'bg-slate-50 opacity-75';
                            const toggleBtn = p.is_active
                                ? `<button onclick="toggleProductVisibility(${p.id}, false)" class="p-1.5 bg-slate-100 text-slate-600 rounded hover:bg-slate-200" title="إخفاء من نقطة البيع"><i data-lucide="eye-off" class="w-4 h-4"></i></button>`
                                : `<button onclick="toggleProductVisibility(${p.id}, true)" class="p-1.5 bg-emerald-50 text-emerald-600 rounded hover:bg-emerald-100" title="إظهار في نقطة البيع"><i data-lucide="eye" class="w-4 h-4"></i></button>`;
                            html += `<tr class="${rowClass} transition border-b border-slate-100"><td class="p-4 font-black text-slate-800 text-base">${p.name}<br><span class="text-xs text-slate-400 font-mono font-normal">${p.barcode || '---'}</span></td><td class="p-4 text-center">${statusBadge}</td><td class="p-4"><span class="bg-slate-100 text-slate-600 px-3 py-1 rounded text-xs font-bold">${p.category || 'عام'}</span></td><td class="p-4 text-center font-mono font-black text-teal-600">${p.price.toFixed(2)}</td><td class="p-4 text-center font-mono font-bold text-slate-500">${p.cost_price.toFixed(2)}</td><td class="p-4 text-center font-mono font-bold ${marginColor}">${margin}%</td><td class="p-4 text-center font-mono font-bold text-lg ${p.stock_quantity <= 0 ? 'text-red-500' : 'text-slate-800'}">${p.stock_quantity}</td><td class="p-4 text-center"><div class="flex justify-center gap-1"><button onclick="editProduct(${p.id})" class="p-1.5 bg-blue-50 text-blue-600 rounded hover:bg-blue-100" title="تعديل"><i data-lucide="edit-3" class="w-4 h-4"></i></button><button onclick="openInventoryAdjust(${p.id}, 'Count')" class="p-1.5 bg-orange-50 text-orange-600 rounded hover:bg-orange-100" title="جرد"><i data-lucide="clipboard-list" class="w-4 h-4"></i></button><button onclick="openInventoryAdjust(${p.id}, 'Damage')" class="p-1.5 bg-red-50 text-red-600 rounded hover:bg-red-100" title="تسجيل تالف"><i data-lucide="alert-triangle" class="w-4 h-4"></i></button>${toggleBtn}</div></td></tr>`;
                        });
                    }
                    tbody.innerHTML = html; lucide.createIcons();
                } catch(e) { tbody.innerHTML = `<tr><td colspan="8" class="text-center p-8 text-red-500 font-bold">تعذر تحميل الأصناف</td></tr>`; }
            }

            async function toggleProductVisibility(id, show) {
                try {
                    const res = await fetch(`/api/pos/products/${id}/visibility`, { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({is_active: show}) });
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail || 'تعذر تحديث حالة الصنف');
                    showToast(data.message || 'تم تحديث الصنف', 'success');
                    await fetchCategories();
                    await fetchProducts();
                    await fetchManagerProducts();
                    if(currentApp === 'purchases') fetchPOProducts();
                } catch(e) { showToast(e.message, 'error'); }
            }

            async function openCategoryManagerModal() {
                document.getElementById('categoryManagerModal').classList.remove('hidden');
                setTimeout(() => document.getElementById('categoryManagerContent').classList.remove('scale-95'), 50);
                resetCategoryForm();
                await fetchCategoriesFull();
                lucide.createIcons();
            }
            function closeCategoryManagerModal() { document.getElementById('categoryManagerContent').classList.add('scale-95'); setTimeout(() => document.getElementById('categoryManagerModal').classList.add('hidden'), 200); }
            function resetCategoryForm() { document.getElementById('cat_id').value=''; document.getElementById('cat_name').value=''; document.getElementById('cat_sort').value='0'; document.getElementById('cat_desc').value=''; document.getElementById('cat_active').checked=true; }
            async function fetchCategoriesFull() {
                const tbody = document.getElementById('categoriesManagerBody');
                tbody.innerHTML = `<tr><td colspan="5" class="text-center p-6 text-slate-400">جاري التحميل...</td></tr>`;
                try {
                    const res = await fetch('/api/pos/categories/full?include_inactive=true');
                    window.categoriesFull = await res.json();
                    if(!window.categoriesFull.length) { tbody.innerHTML = `<tr><td colspan="5" class="text-center p-6 text-slate-400">لا توجد أقسام</td></tr>`; return; }
                    tbody.innerHTML = window.categoriesFull.map(c => {
                        const badge = c.is_active ? `<span class="bg-emerald-100 text-emerald-700 px-2 py-1 rounded text-xs font-black">ظاهر</span>` : `<span class="bg-slate-200 text-slate-500 px-2 py-1 rounded text-xs font-black">مخفي</span>`;
                        const toggle = c.is_active ? `<button onclick="toggleCategoryVisibility(${c.id}, false)" class="p-1.5 bg-slate-100 text-slate-600 rounded" title="إخفاء القسم"><i data-lucide="eye-off" class="w-4 h-4"></i></button>` : `<button onclick="toggleCategoryVisibility(${c.id}, true)" class="p-1.5 bg-emerald-50 text-emerald-600 rounded" title="إظهار القسم"><i data-lucide="eye" class="w-4 h-4"></i></button>`;
                        return `<tr class="border-b border-slate-100 hover:bg-slate-50"><td class="p-3 font-black text-slate-800">${c.name}<br><span class="text-xs text-slate-400 font-normal">${c.description || ''}</span></td><td class="p-3 text-center">${badge}</td><td class="p-3 text-center font-mono font-bold">${c.product_count}</td><td class="p-3 text-center font-mono">${c.sort_order}</td><td class="p-3 text-center"><div class="flex justify-center gap-1"><button onclick="editCategory(${c.id})" class="p-1.5 bg-blue-50 text-blue-600 rounded"><i data-lucide="edit-3" class="w-4 h-4"></i></button>${toggle}</div></td></tr>`;
                    }).join('');
                    lucide.createIcons();
                } catch(e) { tbody.innerHTML = `<tr><td colspan="5" class="text-center p-6 text-red-500 font-bold">تعذر تحميل الأقسام</td></tr>`; }
            }
            function editCategory(id) { const c = (window.categoriesFull || []).find(x => x.id === id); if(!c) return; document.getElementById('cat_id').value=c.id; document.getElementById('cat_name').value=c.name; document.getElementById('cat_sort').value=c.sort_order || 0; document.getElementById('cat_desc').value=c.description || ''; document.getElementById('cat_active').checked=!!c.is_active; document.getElementById('cat_name').focus(); }
            async function submitCategoryForm(e) {
                e.preventDefault();
                const id = document.getElementById('cat_id').value;
                const payload = { name: document.getElementById('cat_name').value.trim(), description: document.getElementById('cat_desc').value.trim() || null, sort_order: parseInt(document.getElementById('cat_sort').value || '0'), is_active: document.getElementById('cat_active').checked };
                try {
                    const res = await fetch(id ? `/api/pos/categories/${id}` : '/api/pos/categories', { method: id ? 'PUT' : 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail || 'تعذر حفظ القسم');
                    showToast('تم حفظ القسم', 'success'); resetCategoryForm(); await fetchCategories(); await fetchCategoriesFull(); await fetchManagerProducts();
                } catch(e) { showToast(e.message, 'error'); }
            }
            async function toggleCategoryVisibility(id, show) {
                try {
                    const res = await fetch(`/api/pos/categories/${id}/visibility`, { method: 'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({is_active: show}) });
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail || 'تعذر تحديث القسم');
                    showToast(data.message || 'تم تحديث القسم', 'success'); await fetchCategories(); await fetchCategoriesFull(); await fetchProducts(); await fetchManagerProducts();
                } catch(e) { showToast(e.message, 'error'); }
            }

            function editProduct(id) {
                const p = managerProductsList.find(x => x.id === id); if(!p) return;
                document.getElementById('p_id').value = p.id;
                document.getElementById('p_name').value = p.name;
                document.getElementById('p_barcode').value = p.barcode || '';
                const catSelect = document.getElementById('p_category'); catSelect.innerHTML = categories.filter(c => c !== 'الكل').map(c => `<option value="${c}">${c}</option>`).join(''); if(!categories.includes(p.category)) catSelect.innerHTML += `<option value="${p.category}">${p.category}</option>`; catSelect.value = p.category || 'عام';
                document.getElementById('p_price').value = p.price; document.getElementById('p_cost').value = p.cost_price; document.getElementById('p_uom').value = p.uom || 'حبة'; document.getElementById('p_stock').value = p.stock_quantity;
                document.getElementById('addProductModal').classList.remove('hidden'); setTimeout(() => document.getElementById('addProductContent').classList.remove('scale-95'), 50); 
            }

            function openAddProductModal() { 
                const catSelect = document.getElementById('p_category'); catSelect.innerHTML = categories.filter(c => c !== 'الكل').map(c => `<option value="${c}">${c}</option>`).join(''); if(!catSelect.innerHTML) catSelect.innerHTML = '<option value="عام">عام</option>';
                document.getElementById('addProductForm').reset(); document.getElementById('p_id').value = '';
                document.getElementById('categorySelectContainer').classList.remove('hidden'); document.getElementById('categoryInputContainer').classList.add('hidden');
                document.getElementById('addProductModal').classList.remove('hidden'); setTimeout(() => document.getElementById('addProductContent').classList.remove('scale-95'), 50); document.getElementById('p_name').focus(); 
            }
            function closeAddProductModal() { document.getElementById('addProductContent').classList.add('scale-95'); setTimeout(() => { document.getElementById('addProductModal').classList.add('hidden'); document.getElementById('addProductForm').reset(); }, 200); }
            
            function toggleNewCategoryInput() { document.getElementById('categorySelectContainer').classList.toggle('hidden'); document.getElementById('categoryInputContainer').classList.toggle('hidden'); if(!document.getElementById('categoryInputContainer').classList.contains('hidden')) document.getElementById('p_new_category').focus(); }
            async function confirmNewCategory() {
                const val = document.getElementById('p_new_category').value.trim(); if(!val) return;
                try {
                    const res = await fetch('/api/pos/categories', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({name: val, sort_order: 0, is_active: true}) });
                    const data = await res.json(); if(!res.ok && !(data.detail || '').includes('موجود')) throw new Error(data.detail || 'تعذر إضافة القسم');
                    await fetchCategories();
                    const select = document.getElementById('p_category'); select.innerHTML = categories.filter(c => c !== 'الكل').map(c => `<option value="${c}">${c}</option>`).join(''); select.value = val;
                    document.getElementById('p_new_category').value = '';
                    toggleNewCategoryInput(); showToast('تم إضافة القسم', 'success');
                } catch(e) { showToast(e.message, 'error'); }
            }

            async function submitNewProduct(e) {
                e.preventDefault(); const btn = document.getElementById('saveProductBtn'); const originalHtml = btn.innerHTML; btn.innerHTML = '<i data-lucide="loader-2" class="w-5 h-5 animate-spin"></i>'; btn.disabled = true;
                const p_id = document.getElementById('p_id').value;
                const payload = { name: document.getElementById('p_name').value.trim(), barcode: document.getElementById('p_barcode').value.trim() || null, category: document.getElementById('p_category').value.trim(), price: parseFloat(document.getElementById('p_price').value), cost_price: parseFloat(document.getElementById('p_cost').value) || 0, uom: document.getElementById('p_uom').value, stock_quantity: parseFloat(document.getElementById('p_stock').value), is_taxable: false };
                try {
                    const method = p_id ? 'PUT' : 'POST'; const url = p_id ? `/api/pos/products/${p_id}` : '/api/pos/products';
                    const res = await fetch(url, { method: method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); const data = await res.json(); if(!res.ok) throw new Error(data.detail);
                    closeAddProductModal(); await fetchCategories(); fetchProducts(); if(currentApp === 'products') fetchManagerProducts(); if(currentApp === 'purchases') fetchPOProducts(); if(!document.getElementById('categoryManagerModal').classList.contains('hidden')) fetchCategoriesFull();
                    showToast(p_id ? 'تم تعديل الصنف' : 'تم الحفظ', 'success');
                } catch(error) { showToast(error.message, 'error'); } finally { btn.innerHTML = originalHtml; btn.disabled = false; lucide.createIcons(); }
            }

            function openInventoryAdjust(id, type) {
                const p = managerProductsList.find(x => x.id === id); if(!p) return;
                document.getElementById('adj_product_id').value = p.id;
                document.getElementById('adj_type').value = type;
                document.getElementById('adj_product_name').innerText = p.name;
                document.getElementById('adj_current_qty').value = p.stock_quantity;
                document.getElementById('adj_new_qty').value = '';
                
                if(type === 'Damage') {
                    document.getElementById('adjModalTitle').innerHTML = '<i data-lucide="alert-triangle" class="w-6 h-6 text-red-600"></i> تسجيل بضاعة تالفة';
                    document.getElementById('adj_input_label').innerText = 'الكمية التالفة (ستخصم)';
                } else {
                    document.getElementById('adjModalTitle').innerHTML = '<i data-lucide="clipboard-list" class="w-6 h-6 text-orange-600"></i> جرد المخزون';
                    document.getElementById('adj_input_label').innerText = 'الكمية الفعلية الجديدة';
                }
                document.getElementById('inventoryAdjustModal').classList.remove('hidden'); setTimeout(() => document.getElementById('inventoryAdjustContent').classList.remove('scale-95'), 50);
                lucide.createIcons();
            }
            function closeInventoryAdjustModal() { document.getElementById('inventoryAdjustContent').classList.add('scale-95'); setTimeout(() => document.getElementById('inventoryAdjustModal').classList.add('hidden'), 200); }

            async function submitInventoryAdjustment(e) {
                e.preventDefault();
                const payload = { product_id: parseInt(document.getElementById('adj_product_id').value), type: document.getElementById('adj_type').value, quantity: parseFloat(document.getElementById('adj_new_qty').value), notes: document.getElementById('adj_notes').value };
                try {
                    const res = await fetch('/api/pos/inventory/adjust', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
                    const data = await res.json(); if(!res.ok) throw new Error(data.detail);
                    showToast('تم تحديث المخزون', 'success'); closeInventoryAdjustModal(); fetchManagerProducts();
                } catch(err) { showToast(err.message, 'error'); }
            }

            function initPurchasesView() { fetchSuppliers(); fetchPOProducts(); fetchPOHistory(); fetchPurchaseReturnHistory(); poCart = []; renderPOCart(); }
            
            async function fetchSuppliers() {
                try {
                    const res = await fetch('/api/pos/suppliers'); suppliersList = await res.json();
                    let html = '<option value="">-- اختر المورد --</option>';
                    suppliersList.forEach(s => { html += `<option value="${s.id}">${s.name} ${s.company ? '('+s.company+')' : ''}</option>`; });
                    document.getElementById('po_supplier').innerHTML = html;
                } catch(e) {}
            }
            
            async function promptNewSupplier() {
                const name = prompt("أدخل اسم المورد الجديد:"); if(!name) return;
                const phone = prompt("رقم جوال المورد (اختياري):") || "";
                const company = prompt("اسم الشركة (اختياري):") || "";
                try {
                    await fetch('/api/pos/suppliers', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({name, phone, company}) });
                    showToast('تمت إضافة المورد', 'success'); fetchSuppliers();
                } catch(e) {}
            }
            
            async function fetchPOProducts() {
                try {
                    const res = await fetch(`/api/pos/search?limit=500`); const data = await res.json();
                    let html = '<option value="">-- اختر الصنف للشراء --</option>';
                    data.products.forEach(p => { html += `<option value="${p.id}" data-cost="${p.cost_price}" data-name="${p.name}">${p.name} (تكلفة: ${p.cost_price.toFixed(2)})</option>`; });
                    const select = document.getElementById('po_product'); select.innerHTML = html;
                    select.onchange = (e) => { const opt = e.target.options[e.target.selectedIndex]; if(opt.value) { document.getElementById('po_cost').value = opt.getAttribute('data-cost'); document.getElementById('po_qty').focus(); } };
                } catch(e) {}
            }

            function addPoItem() {
                const select = document.getElementById('po_product'); const opt = select.options[select.selectedIndex];
                const id = parseInt(select.value); const qty = parseFloat(document.getElementById('po_qty').value); const cost = parseFloat(document.getElementById('po_cost').value);
                if(!id || isNaN(qty) || qty <= 0 || isNaN(cost) || cost < 0) { showToast('تأكد من إدخال الصنف والكمية والتكلفة', 'error'); return; }
                const name = opt.getAttribute('data-name');
                const exist = poCart.find(i => i.product_id === id);
                if(exist) { exist.quantity += qty; exist.cost_price = cost; } else { poCart.push({product_id: id, name, quantity: qty, cost_price: cost}); }
                document.getElementById('po_qty').value = ''; document.getElementById('po_cost').value = ''; select.value = '';
                renderPOCart();
            }

            function removePoItem(id) { poCart = poCart.filter(i => i.product_id !== id); renderPOCart(); }

            function renderPOCart() {
                const tbody = document.getElementById('poItemsList'); let html = ''; let total = 0;
                poCart.forEach(i => {
                    const lineTotal = i.quantity * i.cost_price; total += lineTotal;
                    html += `<tr><td class="p-2 truncate font-bold text-slate-800">${i.name}</td><td class="p-2 text-center font-mono">${i.quantity}</td><td class="p-2 text-center font-mono">${i.cost_price.toFixed(2)}</td><td class="p-2 text-center"><button type="button" onclick="removePoItem(${i.product_id})" class="text-red-400 hover:text-red-600"><i data-lucide="trash-2" class="w-4 h-4"></i></button></td></tr>`;
                });
                tbody.innerHTML = html; document.getElementById('poTotalDisplay').innerText = total.toFixed(2); lucide.createIcons();
            }

            function togglePoPaymentFields() {
                const method = document.getElementById('po_payment_method')?.value || 'Cash';
                const paidInput = document.getElementById('po_paid_amount');
                if(!paidInput) return;
                paidInput.placeholder = method === 'Credit' ? 'اتركه فارغاً إذا لم تدفع شيء' : 'كامل المبلغ';
                if(method !== 'Credit') paidInput.value = '';
            }

            async function submitPurchaseOrder(e) {
                e.preventDefault(); if(poCart.length === 0) { showToast('القائمة فارغة', 'error'); return; }
                const btn = document.getElementById('btnSubmitPO'); btn.disabled = true; btn.innerHTML = '<i data-lucide="loader-2" class="w-5 h-5 animate-spin"></i>';
                const supplier_id = document.getElementById('po_supplier').value ? parseInt(document.getElementById('po_supplier').value) : null;
                const payment_method = document.getElementById('po_payment_method').value || 'Cash';
                const paidRaw = document.getElementById('po_paid_amount').value;
                if(payment_method === 'Credit' && !supplier_id) { showToast('الشراء الآجل يتطلب اختيار مورد', 'error'); btn.disabled = false; btn.innerHTML = '<i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد واستلام البضاعة'; lucide.createIcons(); return; }
                const payload = { supplier_id, payment_method, paid_amount: paidRaw ? parseFloat(paidRaw) : null, items: poCart.map(i => ({product_id: i.product_id, quantity: i.quantity, cost_price: i.cost_price})) };
                try {
                    const res = await fetch('/api/pos/purchases', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
                    const data = await res.json().catch(() => ({}));
                    if(!res.ok) throw new Error(data.detail || "فشل الحفظ");
                    showToast('تم اعتماد الشراء وتحديث المخزون بنجاح', 'success');
                    poCart = []; renderPOCart(); fetchPOHistory(); fetchSuppliers(); document.getElementById('poForm').reset(); togglePoPaymentFields();
                } catch(err) { showToast(err.message, 'error'); } finally { btn.disabled = false; btn.innerHTML = '<i data-lucide="check-circle" class="w-5 h-5"></i> اعتماد واستلام البضاعة'; lucide.createIcons(); }
            }

            async function fetchPOHistory() {
                const tbody = document.getElementById('poHistoryBody'); tbody.innerHTML = `<tr><td colspan="7" class="text-center p-8"><i data-lucide="loader-2" class="w-6 h-6 animate-spin mx-auto text-slate-400"></i></td></tr>`; lucide.createIcons();
                try {
                    const res = await fetch('/api/pos/purchases'); const data = await res.json();
                    let html = ''; if(data.length === 0) html = `<tr><td colspan="7" class="text-center p-8 text-slate-400">لا توجد عمليات شراء</td></tr>`;
                    data.forEach(po => { const orderNo = po.purchase_number || po.uuid || po.id; html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-mono text-xs text-slate-500">${new Date(po.timestamp+'Z').toLocaleDateString('ar-SA')}</td><td class="p-4 font-mono font-black text-blue-700">${orderNo}</td><td class="p-4 font-bold text-slate-800">${po.supplier_name}</td><td class="p-4 text-center text-xs font-black"><span class="px-2 py-1 rounded bg-slate-100 text-slate-700">${po.payment_method_label || po.payment_method}</span></td><td class="p-4 text-center font-mono text-emerald-600 font-black">${(po.paid_amount || 0).toFixed(2)}</td><td class="p-4 text-center font-mono text-red-600 font-black">${(po.due_amount || 0).toFixed(2)}</td><td class="p-4 text-center font-mono font-black text-blue-600">${po.total_amount.toFixed(2)}</td></tr>`; });
                    tbody.innerHTML = html;
                } catch(e) {}
            }

            async function searchPurchaseForReturn() {
                const q = (document.getElementById('purchaseReturnSearchInput')?.value || '').trim();
                if(!q) { showToast('أدخل رقم أمر الشراء', 'error'); return; }
                try {
                    const res = await fetch(`/api/pos/purchase-returns/search?q=${encodeURIComponent(q)}`);
                    const data = await res.json().catch(() => ({}));
                    if(!res.ok) throw new Error(data.detail || 'لم يتم العثور على أمر الشراء');
                    purchaseReturnContext = data;
                    renderPurchaseReturnSearchResult(data);
                } catch(err) { purchaseReturnContext = null; showToast(err.message, 'error'); }
            }
            function renderPurchaseReturnSearchResult(data) {
                const info = document.getElementById('purchaseReturnInfo');
                info.classList.remove('hidden');
                info.innerHTML = `<div class="grid grid-cols-2 md:grid-cols-4 gap-2 font-bold"><div>أمر الشراء: <span class="font-mono text-orange-700">${data.purchase_number}</span></div><div>المورد: ${safe(data.supplier_name)}</div><div>الدفع: ${safe(data.payment_method_label)}</div><div>الإجمالي: <span class="font-mono">${money(data.total_amount)}</span></div></div>`;
                const tbody = document.getElementById('purchaseReturnItemsBody');
                let html = '';
                (data.items || []).forEach(i => {
                    const disabled = (i.remaining_qty || 0) <= 0 ? 'disabled' : '';
                    html += `<tr class="border-b border-slate-100 hover:bg-slate-50"><td class="p-2 font-black text-slate-800">${safe(i.product_name)}</td><td class="p-2 text-center font-mono">${num(i.purchased_qty)}</td><td class="p-2 text-center font-mono text-orange-700">${num(i.returned_qty)}</td><td class="p-2 text-center font-mono font-black text-emerald-700">${num(i.remaining_qty)}</td><td class="p-2 text-center font-mono ${i.current_stock < i.remaining_qty ? 'text-red-600 font-black' : ''}">${num(i.current_stock)}</td><td class="p-2 text-center font-mono">${money(i.cost_price)}</td><td class="p-2 text-center"><input ${disabled} id="pr_qty_${i.purchase_item_id}" type="number" min="0" max="${i.remaining_qty}" step="0.01" class="w-24 border border-slate-300 rounded-lg p-1.5 text-center font-mono" placeholder="0"></td></tr>`;
                });
                if(!html) html = `<tr><td colspan="7" class="p-6 text-center text-slate-400">لا توجد أصناف قابلة للإرجاع</td></tr>`;
                tbody.innerHTML = html;
            }
            async function executePurchaseReturn() {
                if(!purchaseReturnContext) { showToast('ابحث عن أمر الشراء أولاً', 'error'); return; }
                const items = [];
                (purchaseReturnContext.items || []).forEach(i => {
                    const el = document.getElementById(`pr_qty_${i.purchase_item_id}`);
                    const qty = el ? parseFloat(el.value || '0') : 0;
                    if(qty > 0) items.push({ purchase_item_id: i.purchase_item_id, product_id: i.product_id, quantity: qty });
                });
                if(items.length === 0) { showToast('أدخل كمية واحدة على الأقل', 'error'); return; }
                try {
                    const payload = { purchase_number: purchaseReturnContext.purchase_number, notes: document.getElementById('purchaseReturnNotes')?.value || '', items };
                    const res = await fetch('/api/pos/purchase-returns/execute', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
                    const data = await res.json().catch(() => ({}));
                    if(!res.ok) throw new Error(data.detail || 'فشل تنفيذ مرتجع الشراء');
                    showToast(`تم مرتجع الشراء رقم ${data.purchase_return_number}`, 'success');
                    document.getElementById('purchaseReturnNotes').value = '';
                    await searchPurchaseForReturn(); fetchPurchaseReturnHistory(); fetchPOHistory(); fetchSuppliers(); fetchPOProducts();
                } catch(err) { showToast(err.message, 'error'); }
            }
            async function fetchPurchaseReturnHistory() {
                const tbody = document.getElementById('purchaseReturnHistoryBody');
                if(!tbody) return;
                tbody.innerHTML = `<tr><td colspan="5" class="p-6 text-center"><i data-lucide="loader-2" class="w-5 h-5 animate-spin mx-auto text-slate-400"></i></td></tr>`; lucide.createIcons();
                try {
                    const res = await fetch('/api/pos/purchase-returns?page_size=30');
                    const data = await res.json();
                    let html = '';
                    (data.items || []).forEach(r => { html += `<tr class="border-b border-slate-100 hover:bg-slate-50"><td class="p-3 font-mono font-black text-orange-700">${r.purchase_return_number}</td><td class="p-3 font-mono">${r.purchase_number}</td><td class="p-3 font-bold">${safe(r.supplier_name)}</td><td class="p-3 text-center font-mono">${num(r.returned_items_count)}</td><td class="p-3 text-center font-mono font-black">${money(r.total_returned)}</td></tr>`; });
                    if(!html) html = `<tr><td colspan="5" class="p-6 text-center text-slate-400">لا توجد مرتجعات شراء</td></tr>`;
                    tbody.innerHTML = html;
                } catch(e) { tbody.innerHTML = `<tr><td colspan="5" class="p-6 text-center text-red-500">تعذر تحميل السجل</td></tr>`; }
            }

            function switchFinanceTab(tabId) { document.querySelectorAll('.finance-content').forEach(el => el.classList.add('hidden')); document.getElementById(tabId).classList.remove('hidden'); document.querySelectorAll('.finance-tab').forEach(el => el.classList.remove('active')); document.getElementById('btn-' + tabId).classList.add('active'); if(tabId === 'tab-expenses') fetchGeneralExpenses(); if(tabId === 'tab-employees') fetchFinanceEmployees(); if(tabId === 'tab-advances') fetchAdvances(); if(tabId === 'tab-salaries') fetchSalaries(); }
            function initFinanceView() { switchFinanceTab('tab-reports'); }

            async function generateReport() {
                const type = document.getElementById('reportType').value;
                const startDate = document.getElementById('reportStartDate').value;
                const endDate = document.getElementById('reportEndDate').value;
                const nameFilter = (document.getElementById('reportNameFilter')?.value || '').trim();
                const area = document.getElementById('reportPreviewArea');
                const money = v => Number(v || 0).toFixed(2);
                const qty = v => Number(v || 0).toFixed(2).replace(/\\.00$/, '');
                const safe = v => (v === null || v === undefined || v === '') ? '-' : v;
                const dt = v => v ? new Date(v + (String(v).endsWith('Z') ? '' : 'Z')).toLocaleDateString('ar-SA') : '-';
                const badge = (text, cls='bg-slate-100 text-slate-700') => `<span class="px-2 py-1 rounded-lg text-xs font-black ${cls}">${safe(text)}</span>`;
                const cards = rows => `<div class="grid grid-cols-2 md:grid-cols-4 gap-3 mb-6">${rows.map(r => `<div class="border border-slate-300 bg-slate-50 rounded-xl p-4 text-center"><p class="text-xs font-bold text-slate-500 mb-1">${r[0]}</p><p class="font-mono text-xl font-black ${r[2] || 'text-slate-800'}">${r[1]}</p></div>`).join('')}</div>`;
                const table = (heads, rows) => `<table class="w-full text-right text-xs border-collapse border border-slate-300 mb-6"><thead class="bg-slate-800 text-white"><tr>${heads.map(h => `<th class="p-2 border border-slate-700 ${h[1] || ''}">${h[0] || h}</th>`).join('')}</tr></thead><tbody>${rows.length ? rows.map(row => `<tr>${row.map(c => `<td class="p-2 border border-slate-300 align-top">${c}</td>`).join('')}</tr>`).join('') : `<tr><td colspan="${heads.length}" class="p-6 text-center text-slate-400 font-bold">لا توجد بيانات</td></tr>`}</tbody></table>`;

                area.innerHTML = '<i data-lucide="loader-2" class="w-12 h-12 animate-spin m-auto text-teal-600"></i>'; lucide.createIcons();

                try {
                    const res = await fetch(`/api/pos/reports/generate?type=${type}&start_date=${startDate}&end_date=${endDate}&name_filter=${encodeURIComponent(nameFilter)}`);
                    const data = await res.json();
                    if(!res.ok) throw new Error(data.detail || 'فشل توليد التقرير');

                    let body = '';
                    if(type === 'dashboard') {
                        body += cards([
                            ['مبيعات الفترة', money(data.sales_total), 'text-teal-700'],
                            ['المرتجعات', money(data.returns_total), 'text-red-600'],
                            ['صافي المبيعات', money(data.net_sales), 'text-blue-700'],
                            ['عدد الفواتير', data.count, 'text-slate-800'],
                            ['متوسط الفاتورة', money(data.avg), 'text-slate-800']
                        ]);
                        body += `<h3 class="font-black text-lg mb-3 border-b pb-2">الأصناف الأكثر مبيعاً</h3>`;
                        body += table([['الصنف'], ['الكمية', 'text-center']], (data.top_products || []).map(p => [safe(p.name), `<span class="font-mono font-black">${qty(p.qty)}</span>`]));
                    }
                    else if(type === 'invoices_history') {
                        body += cards([['عدد الفواتير', data.count], ['إجمالي الفترة', money(data.total), 'text-teal-700']]);
                        body += table([['التاريخ'], ['رقم الفاتورة', 'text-center'], ['العميل'], ['الدفع', 'text-center'], ['الكاشير'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center'], ['الإجمالي', 'text-center']], (data.items || []).map(i => [i.date, `<span class="font-mono font-black">${i.invoice_number || i.uuid}</span>`, safe(i.customer), badge(i.method), safe(i.cashier), money(i.paid_amount), money(i.due_amount), `<span class="font-mono font-black">${money(i.total)}</span>`]));
                    }
                    else if(type === 'sales') {
                        body += cards([
                            ['عدد الفواتير', data.count], ['إجمالي المبيعات', money(data.gross_sales), 'text-teal-700'], ['الخصومات', money(data.discount), 'text-red-600'],
                            ['صافي المبيعات بعد المرتجعات', money(data.net_sales), 'text-emerald-700'], ['النقد', money(data.cash)], ['مدى', money(data.mada)], ['الآجل', money(data.credit)],
                            ['متوسط الفاتورة', money(data.avg_invoice)], ['أعلى فاتورة', money(data.highest_invoice)], ['أقل فاتورة', money(data.lowest_invoice)]
                        ]);
                        body += `<h3 class="font-black mb-3">أفضل الأصناف</h3>` + table([['الصنف'], ['الكمية', 'text-center'], ['الإجمالي', 'text-center']], (data.top_products || []).map(p => [safe(p.name), qty(p.qty), money(p.total)]));
                        body += `<h3 class="font-black mb-3">أكثر العملاء شراءً</h3>` + table([['العميل'], ['الإجمالي', 'text-center']], (data.top_customers || []).map(c => [safe(c.name), money(c.total)]));
                    }
                    else if(type === 'purchases') {
                        body += cards([
                            ['عدد فواتير الشراء', data.count], ['إجمالي المشتريات', money(data.total), 'text-blue-700'], ['مرتجعات الشراء', money(data.purchase_returns_total || 0), 'text-orange-700'], ['صافي المشتريات', money(data.net_total || data.total), 'text-emerald-700'],
                            ['كاش', money(data.cash), 'text-emerald-700'], ['مدى/بنك', money(data.mada), 'text-blue-700'], ['آجل', money(data.credit), 'text-red-600'], ['المدفوع', money(data.paid), 'text-emerald-700'], ['المتبقي للموردين', money(data.due), 'text-red-700']
                        ]);
                        body += `<div class="mb-6 p-4 bg-slate-50 rounded-xl border"><b>المورد الأكثر شراءً:</b> ${safe(data.top_supplier)} | <b>إجمالي الكميات:</b> ${qty(data.total_qty || data.total_quantities || 0)} | <b>كمية مرتجعة:</b> ${qty(data.purchase_returns_qty || 0)} | <b>صافي الكميات:</b> ${qty(data.net_qty || data.total_qty || 0)}</div>`;
                        body += `<h3 class="font-black mb-3">أفضل الأصناف شراءً</h3>` + table([['الصنف'], ['الكمية', 'text-center'], ['الإجمالي', 'text-center']], (data.top_items || []).map(i => [safe(i.name), qty(i.qty), money(i.total)]));
                        if(data.suppliers) body += `<h3 class="font-black mb-3">الموردون حسب المشتريات</h3>` + table([['المورد'], ['الفواتير', 'text-center'], ['الإجمالي', 'text-center'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center'], ['متوسط الفاتورة', 'text-center']], (data.suppliers || []).map(s => [safe(s.name), s.count, money(s.total), money(s.paid), money(s.due), money(s.avg_invoice)]));
                        body += `<h3 class="font-black mb-3">آخر عمليات الشراء</h3>` + table([['التاريخ'], ['رقم الأمر'], ['المورد'], ['طريقة الدفع'], ['الحالة'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center'], ['الإجمالي', 'text-center']], (data.last_purchases || []).map(p => [dt(p.timestamp), p.purchase_number || p.uuid, safe(p.supplier_name), badge(p.payment_method_label), badge(p.payment_status), money(p.paid_amount), money(p.due_amount), money(p.total_amount)]));
                    }
                    else if(type === 'purchase_returns') {
                        body += cards([['عدد مرتجعات الشراء', data.count], ['إجمالي الكمية المرتجعة', qty(data.total_qty), 'text-orange-700'], ['إجمالي قيمة المرتجع', money(data.total), 'text-red-700']]);
                        body += `<h3 class="font-black mb-3">أكثر الأصناف إرجاعاً للموردين</h3>` + table([['الصنف'], ['الكمية', 'text-center'], ['الإجمالي', 'text-center']], (data.top_items || []).map(i => [safe(i.name), qty(i.qty), money(i.total)]));
                        body += `<h3 class="font-black mb-3">سجل مرتجعات الشراء</h3>` + table([['التاريخ'], ['رقم المرتجع'], ['رقم الشراء'], ['المورد'], ['الكمية', 'text-center'], ['الإجمالي', 'text-center'], ['ملاحظات']], (data.items || []).map(r => [dt(r.timestamp), r.purchase_return_number, r.purchase_number, safe(r.supplier), qty(r.qty), money(r.total), safe(r.notes || '-') ]));
                    }
                    else if(type === 'inventory') {
                        body += cards([
                            ['إجمالي الأصناف', data.products_count], ['قيمة المخزون بالتكلفة', money(data.total_cost_value), 'text-slate-900'], ['قيمة المخزون بسعر البيع', money(data.total_retail_value), 'text-teal-700'], ['أصناف ناقصة', data.low_stock_count, 'text-amber-600'], ['أصناف منتهية', data.out_stock_count, 'text-red-600'], ['أصناف راكدة', data.stale_count, 'text-slate-600']
                        ]);
                        body += `<h3 class="font-black mb-3">الأصناف الأكثر مبيعاً</h3>` + table([['الصنف'], ['الكمية', 'text-center']], (data.top_selling || []).map(i => [safe(i.name), qty(i.qty)]));
                        body += `<h3 class="font-black mb-3">تقييم المخزون</h3>` + table([['الصنف'], ['القسم'], ['الكمية', 'text-center'], ['التكلفة', 'text-center'], ['سعر البيع', 'text-center'], ['قيمة التكلفة', 'text-center']], (data.items || []).slice(0, 120).map(i => [safe(i.name), safe(i.category), qty(i.qty), money(i.cost), money(i.price), money(i.total_cost)]));
                    }
                    else if(type === 'returns') {
                        body += cards([
                            ['عدد المرتجعات', data.count], ['عدد الأصناف المرتجعة', data.unique_items], ['إجمالي الكميات', qty(data.total_items)], ['قيمة المرتجع', money(data.total), 'text-red-700'], ['نسبة المرتجع من المبيعات', `${money(data.return_ratio)}%`], ['أكثر صنف مرتجع', data.top_returned_product]
                        ]);
                        body += table([['الصنف'], ['الكمية', 'text-center'], ['قيمة المرتجع', 'text-center']], (data.top_returned || []).map(p => [safe(p.name), qty(p.qty), money(p.total)]));
                    }
                    else if(type === 'pnl') {
                        body += `<div class="border-2 border-slate-800 rounded-xl p-8 bg-white shadow-sm space-y-4 text-sm font-bold">
                            <div class="flex justify-between text-lg border-b-2 border-slate-800 pb-3"><span>إجمالي المبيعات</span><span class="font-mono">${money(data.gross_sales)}</span></div>
                            <div class="flex justify-between text-red-600 border-b border-slate-200 pb-3"><span>(-) المرتجعات</span><span class="font-mono">(${money(data.returns)})</span></div>
                            <div class="flex justify-between text-red-600 border-b border-slate-200 pb-3"><span>الخصومات</span><span class="font-mono">${money(data.discounts)}</span></div>
                            <div class="flex justify-between text-lg text-teal-700 bg-teal-50 p-3 rounded-lg border border-teal-100"><span>صافي المبيعات</span><span class="font-mono">${money(data.net_sales)}</span></div>
                            <div class="flex justify-between text-red-600 border-b border-slate-200 pb-3"><span>(-) تكلفة البضاعة</span><span class="font-mono">(${money(data.cogs)})</span></div>
                            <div class="flex justify-between font-black text-xl border-b-2 border-slate-800 pb-3"><span>مجمل الربح</span><span class="font-mono">${money(data.gross_profit)}</span></div>
                            <div class="flex justify-between"><span>المصروفات</span><span class="font-mono text-red-600">${money(data.expenses)}</span></div>
                            <div class="flex justify-between"><span>الرواتب</span><span class="font-mono text-red-600">${money(data.salaries)}</span></div>
                            <div class="flex justify-between"><span>التوالف</span><span class="font-mono text-red-600">${money(data.damages)}</span></div>
                            <div class="flex justify-between text-red-700 bg-red-50 p-3 rounded-lg border border-red-100"><span>إجمالي المصروفات</span><span class="font-mono">(${money(data.total_opex)})</span></div>
                            <div class="flex justify-between font-black text-2xl p-6 rounded-xl bg-slate-800 text-white"><span>صافي الربح</span><span class="font-mono ${data.net_profit >= 0 ? 'text-emerald-400' : 'text-red-400'}">${money(data.net_profit)}</span></div>
                        </div>`;
                    }
                    else if(type === 'customers') {
                        if(data.filter_name) body += `<div class="mb-4 p-3 rounded-xl bg-sky-50 border border-sky-100 text-sky-800 font-black">نتائج البحث عن العميل: ${safe(data.filter_name)}</div>`;
                        body += cards([['إجمالي العملاء', data.count], ['إجمالي أرصدة العملاء', money(data.total_balance), 'text-red-700'], ['إجمالي حدود الائتمان', money(data.total_credit_limit), 'text-slate-700']]);
                        body += `<h3 class="font-black mb-3">أكثر العملاء شراءً</h3>` + table([['العميل'], ['إجمالي الشراء', 'text-center'], ['آخر عملية شراء', 'text-center']], (data.top_customers || []).map(c => [safe(c.name), money(c.total), dt(c.last_purchase)]));
                        body += `<h3 class="font-black mb-3">أرصدة العملاء ونقاط الولاء</h3>` + table([['العميل'], ['الجوال'], ['الرصيد', 'text-center'], ['حد الائتمان', 'text-center'], ['النقاط', 'text-center'], ['الحالة']], (data.items || []).map(c => [safe(c.name), safe(c.phone), money(c.balance), Number(c.credit_limit||0)>0?money(c.credit_limit):'غير محدود', c.points || 0, c.is_active ? 'نشط' : 'موقوف']));
                        body += `<h3 class="font-black mb-3">فواتير العميل / العملاء</h3>` + table([['رقم الفاتورة'], ['التاريخ'], ['العميل'], ['الدفع'], ['الإجمالي', 'text-center'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center']], (data.invoices || []).map(i => [i.invoice_number, dt(i.date), safe(i.customer), badge(i.payment), money(i.total), money(i.paid), money(i.due)]));
                        body += `<h3 class="font-black mb-3">حركات كشف الحساب</h3>` + table([['التاريخ'], ['العميل'], ['الحركة'], ['مدين', 'text-center'], ['دائن', 'text-center'], ['الرصيد', 'text-center'], ['ملاحظات']], (data.ledger || []).map(r => [dt(r.date), safe(r.customer), badge(r.movement_type), money(r.debit), money(r.credit), money(r.balance_after), safe(r.notes)]));
                    }
                    else if(type === 'suppliers') {
                        if(data.filter_name) body += `<div class="mb-4 p-3 rounded-xl bg-blue-50 border border-blue-100 text-blue-800 font-black">نتائج البحث عن المورد: ${safe(data.filter_name)}</div>`;
                        body += cards([['عدد الموردين', data.count], ['إجمالي مشتريات الموردين', money(data.total_purchases), 'text-blue-700'], ['إجمالي المدفوع', money(data.total_paid), 'text-emerald-700'], ['إجمالي المتبقي', money(data.total_due || data.total_balance), 'text-red-700']]);
                        body += table([['المورد'], ['الشركة'], ['إجمالي المشتريات', 'text-center'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center'], ['رصيد المورد', 'text-center'], ['متوسط الفاتورة', 'text-center'], ['آخر شراء', 'text-center']], (data.items || []).map(s => [safe(s.name), safe(s.company_name), money(s.total), money(s.paid), money(s.due), money(s.balance), money(s.avg_invoice), dt(s.last_purchase)]));
                        body += `<h3 class="font-black mb-3">عمليات الشراء للمورد</h3>` + table([['رقم الشراء'], ['التاريخ'], ['المورد'], ['الدفع'], ['الحالة'], ['الإجمالي', 'text-center'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center']], (data.purchases || []).map(p => [p.purchase_number, dt(p.date), safe(p.supplier), badge(p.payment), badge(p.status), money(p.total), money(p.paid), money(p.due)]));
                        body += `<h3 class="font-black mb-3">كشف حركات المورد</h3>` + table([['التاريخ'], ['المورد'], ['الحركة'], ['مدين', 'text-center'], ['دائن', 'text-center'], ['الرصيد', 'text-center'], ['ملاحظات']], (data.ledger || []).map(r => [dt(r.date), safe(r.supplier), badge(r.movement_type), money(r.debit), money(r.credit), money(r.balance_after), safe(r.notes)]));
                    }
                    else if(type === 'supplier_accounts') {
                        body += cards([['عدد الموردين', data.suppliers_count], ['إجمالي أرصدة الموردين', money(data.total_supplier_balance), 'text-red-700'], ['0-30 يوم', money(data.aging?.['0_30'])], ['31-60 يوم', money(data.aging?.['31_60'])], ['61-90 يوم', money(data.aging?.['61_90'])], ['أكثر من 90 يوم', money(data.aging?.['over_90']), 'text-red-700']]);
                        body += `<h3 class="font-black mb-3">أرصدة الموردين</h3>` + table([['المورد'], ['الشركة'], ['الجوال'], ['الرصيد المستحق', 'text-center']], (data.suppliers || []).map(s => [safe(s.name), safe(s.company_name), safe(s.phone), money(s.balance)]));
                        body += `<h3 class="font-black mb-3">كشف حركات الموردين</h3>` + table([['التاريخ'], ['المورد'], ['الحركة'], ['مدين', 'text-center'], ['دائن', 'text-center'], ['الرصيد بعد الحركة', 'text-center'], ['الدفع'], ['ملاحظات']], (data.ledger || []).map(r => [dt(r.timestamp), safe(r.supplier), badge(r.movement_type), money(r.debit), money(r.credit), money(r.balance_after), badge(r.payment_method_label), safe(r.notes)]));
                    }
                    else if(type === 'credit_sales') {
                        body += cards([['عدد فواتير الآجل', data.count], ['إجمالي المبيعات الآجلة', money(data.total_credit_sales), 'text-blue-700'], ['المدفوع', money(data.paid), 'text-emerald-700'], ['المتبقي', money(data.remaining), 'text-red-700'], ['0-30 يوم', money(data.aging?.['0_30'])], ['31-60 يوم', money(data.aging?.['31_60'])], ['61-90 يوم', money(data.aging?.['61_90'])], ['أكثر من 90 يوم', money(data.aging?.['over_90']), 'text-red-700']]);
                        body += table([['رقم الفاتورة'], ['العميل'], ['التاريخ'], ['الإجمالي', 'text-center'], ['المدفوع', 'text-center'], ['المتبقي', 'text-center']], (data.items || []).map(i => [i.invoice_number, safe(i.customer), dt(i.date), money(i.total), money(i.paid), money(i.due)]));
                    }
                    else if(type === 'expenses') {
                        body += cards([['إجمالي المصروفات', money(data.total), 'text-red-700']]);
                        body += table([['التاريخ'], ['التصنيف'], ['المبلغ', 'text-center'], ['ملاحظات']], (data.items || []).map(e => [e.date, safe(e.category), money(e.amount), safe(e.notes)]));
                    }
                    else if(type === 'hr' || type === 'employees') {
                        if(data.filter_name) body += `<div class="mb-4 p-3 rounded-xl bg-indigo-50 border border-indigo-100 text-indigo-800 font-black">نتائج البحث عن الموظف: ${safe(data.filter_name)}</div>`;
                        body += cards([
                            ['عدد الموظفين', data.employees_count || 0], ['النشطون', data.active_employees_count || 0, 'text-emerald-700'],
                            ['عدد مسيرات الرواتب', data.salaries_count], ['الرواتب الأساسية', money(data.total_salaries), 'text-blue-700'],
                            ['إجمالي السلف', money(data.total_advances), 'text-amber-700'], ['سلف معلقة', money(data.pending_advances), 'text-red-600'],
                            ['الخصومات', money(data.deductions), 'text-red-600'], ['صافي الرواتب المصروفة', money(data.net_paid), 'text-emerald-700']
                        ]);
                        body += `<h3 class="font-black mb-3">الموظفون</h3>` + table([['الموظف'], ['الجوال'], ['الراتب الأساسي', 'text-center'], ['الحالة', 'text-center'], ['تاريخ الانضمام', 'text-center']], (data.employees || []).map(e => [safe(e.name), safe(e.phone), money(e.base_salary), badge(e.is_active ? 'نشط' : 'موقوف', e.is_active ? 'bg-emerald-100 text-emerald-700' : 'bg-red-100 text-red-700'), dt(e.join_date)]));
                        body += `<h3 class="font-black mb-3">مسيرات الرواتب</h3>` + table([['التاريخ'], ['الموظف'], ['الشهر'], ['الراتب', 'text-center'], ['الخصم', 'text-center'], ['الصافي', 'text-center']], (data.salary_payments || []).map(s => [dt(s.timestamp), safe(s.employee_name), safe(s.month_year), money(s.base_amount), money(s.deducted_advances), `<span class="font-mono font-black text-emerald-700">${money(s.net_paid)}</span>`]));
                        body += `<h3 class="font-black mb-3">السلف والخصومات</h3>` + table([['التاريخ'], ['الموظف'], ['المبلغ', 'text-center'], ['الحالة', 'text-center'], ['ملاحظات']], (data.advances || []).map(a => [dt(a.timestamp), safe(a.employee_name), money(a.amount), badge(a.is_deducted ? 'خُصمت' : 'معلقة', a.is_deducted ? 'bg-emerald-100 text-emerald-700' : 'bg-amber-100 text-amber-700'), safe(a.notes)]));
                    }
                    else if(type === 'damages') {
                        body += cards([['إجمالي خسائر التوالف', money(data.total_loss), 'text-red-700']]);
                        body += table([['التاريخ'], ['الصنف'], ['الكمية التالفة', 'text-center'], ['التكلفة', 'text-center'], ['الخسارة', 'text-center'], ['ملاحظات']], (data.items || []).map(d => [d.date, safe(d.name), qty(d.qty_lost), money(d.cost_price), money(d.loss), safe(d.notes)]));
                    }
                    else {
                        body += `<pre class="text-left dir-ltr bg-slate-50 border rounded-xl p-4 overflow-auto">${JSON.stringify(data, null, 2)}</pre>`;
                    }

                    const html = `<div class="a4-paper w-full min-h-[500px] bg-white p-8 box-border text-slate-900 border border-slate-200">
                        <div class="text-center border-b-2 border-slate-800 pb-4 mb-6">
                            <h1 class="text-3xl font-black mb-2">${data.company}</h1>
                            <h2 class="text-xl font-bold text-slate-600">${data.title}</h2>
                            <p class="text-sm text-slate-500 mt-2 font-bold">الفترة: ${startDate || 'الكل'} إلى ${endDate || 'الكل'} | استخراج: ${data.date}</p>
                        </div>${body}</div>`;

                    document.getElementById('reportA4Container').innerHTML = html;
                    area.innerHTML = `<div class="w-full h-full overflow-y-auto hide-scrollbar flex justify-center items-start"><div class="transform scale-75 origin-top w-[210mm] shadow-lg border border-slate-300 bg-white">${html}</div></div>`;
                } catch(e) { area.innerHTML = `<p class="text-red-500 font-bold text-center m-auto">حدث خطأ أثناء توليد التقرير: ${e.message}</p>`; }
            }

            async function fetchGeneralExpenses() { const tbody = document.getElementById('generalExpensesTableBody'); try { const res = await fetch('/api/pos/finance/expenses'); const data = await res.json(); let html = ''; if(data.length === 0) html = `<tr><td colspan="4" class="text-center p-6 text-slate-400">لا توجد مصروفات مسجلة</td></tr>`; data.forEach(e => { html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-mono text-xs text-slate-500">${new Date(e.timestamp+'Z').toLocaleString('ar-SA')}</td><td class="p-4"><span class="bg-amber-100 text-amber-800 text-xs px-2 py-1 rounded font-bold">${e.category}</span></td><td class="p-4 font-mono font-black text-amber-600">${e.amount.toFixed(2)}</td><td class="p-4 text-slate-600">${e.notes}</td></tr>`; }); tbody.innerHTML = html; } catch(e) {} }
            async function submitGeneralExpense(e) { e.preventDefault(); const payload = { category: document.getElementById('fin_exp_cat').value, amount: parseFloat(document.getElementById('fin_exp_amt').value), notes: document.getElementById('fin_exp_notes').value }; try { const res = await fetch('/api/pos/finance/expenses', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); if(res.ok) { showToast('تم حفظ المصروف', 'success'); document.getElementById('addGeneralExpenseFormContainer').classList.add('hidden'); e.target.reset(); fetchGeneralExpenses(); } } catch(e) {} }

            async function fetchFinanceEmployees() { const tbody = document.getElementById('employeesTableBody'); try { const res = await fetch('/api/pos/finance/employees'); financeEmployees = await res.json(); let html = ''; if(financeEmployees.length === 0) html = `<tr><td colspan="4" class="text-center p-6 text-slate-400">لا يوجد موظفين</td></tr>`; financeEmployees.forEach(e => { html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-black text-slate-800">${e.name}</td><td class="p-4 font-mono text-slate-500">${e.phone || '-'}</td><td class="p-4 font-mono text-xs text-slate-500">${new Date(e.join_date+'Z').toLocaleDateString('ar-SA')}</td><td class="p-4 font-mono font-black text-teal-600">${e.base_salary.toFixed(2)}</td></tr>`; }); tbody.innerHTML = html; updateEmployeeDropdowns(); } catch(e) {} }
            async function submitEmployee(e) { e.preventDefault(); const payload = { name: document.getElementById('fin_emp_name').value, phone: document.getElementById('fin_emp_phone').value, base_salary: parseFloat(document.getElementById('fin_emp_salary').value) }; try { const res = await fetch('/api/pos/finance/employees', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); if(res.ok) { showToast('تمت إضافة الموظف', 'success'); document.getElementById('addEmployeeFormContainer').classList.add('hidden'); e.target.reset(); fetchFinanceEmployees(); } } catch(e) {} }
            function updateEmployeeDropdowns() { const options = '<option value="">-- اختر الموظف --</option>' + financeEmployees.map(e => `<option value="${e.id}">${e.name}</option>`).join(''); document.querySelectorAll('.emp-select-dropdown').forEach(el => el.innerHTML = options); }

            async function fetchAdvances() { const tbody = document.getElementById('advancesTableBody'); try { const res = await fetch('/api/pos/finance/advances'); const data = await res.json(); let html = ''; if(data.length === 0) html = `<tr><td colspan="5" class="text-center p-6 text-slate-400">لا توجد سحبيات مسجلة</td></tr>`; data.forEach(a => { const statusBadge = a.is_deducted ? '<span class="bg-emerald-100 text-emerald-700 px-2 py-1 rounded text-xs font-bold">خُصمت</span>' : '<span class="bg-rose-100 text-rose-700 px-2 py-1 rounded text-xs font-bold">معلقة</span>'; html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-mono text-xs text-slate-500">${new Date(a.timestamp+'Z').toLocaleDateString('ar-SA')}</td><td class="p-4 font-bold text-slate-800">${a.employee_name}</td><td class="p-4 font-mono font-black text-rose-600">${a.amount.toFixed(2)}</td><td class="p-4 text-slate-600 text-xs">${a.notes || '-'}</td><td class="p-4 text-center">${statusBadge}</td></tr>`; }); tbody.innerHTML = html; } catch(e) {} }
            async function submitAdvance(e) { e.preventDefault(); const payload = { employee_id: parseInt(document.getElementById('fin_adv_emp').value), amount: parseFloat(document.getElementById('fin_adv_amt').value), notes: document.getElementById('fin_adv_notes').value }; try { const res = await fetch('/api/pos/finance/advances', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); if(res.ok) { showToast('تم تسجيل السحبية', 'success'); document.getElementById('addAdvanceFormContainer').classList.add('hidden'); e.target.reset(); fetchAdvances(); } } catch(e) {} }

            async function fetchSalaries() { const tbody = document.getElementById('salariesTableBody'); try { const res = await fetch('/api/pos/finance/salaries'); const data = await res.json(); let html = ''; if(data.length === 0) html = `<tr><td colspan="6" class="text-center p-6 text-slate-400">لا يوجد رواتب مصروفة</td></tr>`; data.forEach(s => { html += `<tr class="hover:bg-slate-50 border-b border-slate-100"><td class="p-4 font-mono text-xs text-slate-500">${new Date(s.timestamp+'Z').toLocaleDateString('ar-SA')}</td><td class="p-4 font-bold text-slate-800">${s.employee_name}</td><td class="p-4 font-mono text-slate-600 font-bold">${s.month_year}</td><td class="p-4 text-center font-mono font-bold">${s.base_amount.toFixed(2)}</td><td class="p-4 text-center font-mono font-bold text-rose-500">${s.deducted_advances.toFixed(2)}</td><td class="p-4 text-center font-mono font-black text-emerald-600 bg-emerald-50/50">${s.net_paid.toFixed(2)}</td></tr>`; }); tbody.innerHTML = html; } catch(e) {} }
            async function submitProcessSalary(e) { e.preventDefault(); const payload = { employee_id: parseInt(document.getElementById('fin_sal_emp').value), month_year: document.getElementById('fin_sal_month').value }; try { const res = await fetch('/api/pos/finance/salaries/process', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); const data = await res.json(); if(!res.ok) throw new Error(data.detail); showToast(data.message, 'success'); document.getElementById('processSalaryFormContainer').classList.add('hidden'); e.target.reset(); fetchSalaries(); } catch(e) { showToast(e.message, 'error'); } }

            async function openCustomerModal() { document.getElementById('customerModal').classList.remove('hidden'); setTimeout(() => document.getElementById('customerContent').classList.remove('scale-95'), 50); fetchCustomers(); document.getElementById('customerSearchBox').focus(); }
            function closeCustomerModal() { document.getElementById('customerContent').classList.add('scale-95'); setTimeout(() => document.getElementById('customerModal').classList.add('hidden'), 200); }
            function handleCustomerSearch(event) { clearTimeout(customerSearchTimeout); customerSearchTimeout = setTimeout(() => { fetchCustomers(event.target.value.trim()); }, 400); }
            async function fetchCustomers(query = '') { try { const res = await fetch(`/api/pos/customers?q=${encodeURIComponent(query)}`); const data = await res.json(); let html = ''; if(data.length === 0) html = `<div class="col-span-full text-center p-8 text-slate-400">لا يوجد عملاء</div>`; else data.forEach(c => { const isSelected = c.id === currentCustomerId; html += `<div onclick="selectCustomer(${c.id}, '${c.name}')" class="bg-white p-4 rounded-xl border ${isSelected ? 'border-teal-500 ring-1 ring-teal-500 bg-teal-50/20' : 'border-slate-200'} shadow-sm cursor-pointer hover:shadow-md transition"><div class="flex justify-between items-start mb-2"><div class="font-bold text-slate-800">${c.name}</div>${isSelected ? '<i data-lucide="check-circle-2" class="w-5 h-5 text-teal-600"></i>' : ''}</div><div class="text-sm text-slate-500 flex items-center gap-1"><i data-lucide="phone" class="w-3 h-3"></i> ${c.phone || '---'}</div></div>`; }); document.getElementById('customersGrid').innerHTML = html; lucide.createIcons(); } catch(e) {} }
            function selectCustomer(id, name) { currentCustomerId = id; document.getElementById('currentCustomerName').innerText = name; closeCustomerModal(); }
            

            let crmCustomers = [];
            let crmSelectedCustomer = null;
            let crmSearchTimer = null;
            let crmLastStatement = null;

            function moneyFmt(v) { return (Number(v || 0)).toFixed(2); }
            function safeHtml(v) { return String(v ?? '').replace(/[&<>"]/g, s => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[s])); }
            function dateFmt(v) { if(!v) return '-'; try { return new Date(v + 'Z').toLocaleString('ar-SA'); } catch(e) { return v; } }

            async function openCustomerManagerModal() {
                const modal = document.getElementById('customersManagerModal');
                const content = document.getElementById('customersManagerContent');
                modal.classList.remove('hidden');
                setTimeout(() => content.classList.remove('scale-95'), 50);
                await fetchCrmCustomers();
            }
            function closeCustomerManagerModal() {
                const content = document.getElementById('customersManagerContent');
                content.classList.add('scale-95');
                setTimeout(() => document.getElementById('customersManagerModal').classList.add('hidden'), 200);
            }
            function handleCrmCustomerSearch(event) {
                clearTimeout(crmSearchTimer);
                crmSearchTimer = setTimeout(() => fetchCrmCustomers(event.target.value.trim()), 350);
            }
            async function fetchCrmCustomers(q = '') {
                try {
                    const res = await fetch(`/api/pos/customers?q=${encodeURIComponent(q)}&include_inactive=true&page_size=500`);
                    crmCustomers = await res.json();
                    renderCrmCustomers();
                } catch(e) { showToast('تعذر تحميل العملاء', 'error'); }
            }
            function renderCrmCustomers() {
                const box = document.getElementById('crmCustomersList');
                if(!crmCustomers.length) { box.innerHTML = '<div class="p-8 text-center text-slate-400 font-bold">لا يوجد عملاء</div>'; return; }
                box.innerHTML = crmCustomers.map(c => {
                    const selected = crmSelectedCustomer && crmSelectedCustomer.id === c.id;
                    const inactive = !c.is_active;
                    return `<div onclick="selectCrmCustomer(${c.id})" class="p-4 cursor-pointer hover:bg-slate-50 ${selected ? 'bg-sky-50 border-r-4 border-sky-600' : ''}">
                        <div class="flex justify-between items-start gap-2"><div class="font-black text-slate-800">${safeHtml(c.name)}</div><span class="text-xs px-2 py-1 rounded font-bold ${inactive ? 'bg-rose-100 text-rose-700' : 'bg-emerald-100 text-emerald-700'}">${inactive ? 'موقوف' : 'نشط'}</span></div>
                        <div class="text-xs text-slate-500 mt-1 font-mono">${safeHtml(c.phone || '-')}</div>
                        <div class="mt-2 flex justify-between text-xs font-bold"><span>الرصيد</span><span class="font-mono ${Number(c.balance||0)>0?'text-rose-600':'text-slate-600'}">${moneyFmt(c.balance)}</span></div>
                    </div>`;
                }).join('');
            }
            async function selectCrmCustomer(id) {
                crmSelectedCustomer = crmCustomers.find(c => c.id === id) || null;
                renderCrmCustomers();
                if(!crmSelectedCustomer) return;
                document.getElementById('crmEmptyState').classList.add('hidden');
                document.getElementById('crmDetailsPanel').classList.remove('hidden');
                document.getElementById('crmCustomerName').innerText = crmSelectedCustomer.name;
                document.getElementById('crmCustomerPhone').innerText = crmSelectedCustomer.phone || '-';
                document.getElementById('crmCustomerPoints').innerText = crmSelectedCustomer.points || 0;
                document.getElementById('crmCustomerStatus').innerText = crmSelectedCustomer.is_active ? 'نشط' : 'موقوف';
                document.getElementById('crmCustomerBalance').innerText = moneyFmt(crmSelectedCustomer.balance);
                document.getElementById('crmCustomerLimit').innerText = Number(crmSelectedCustomer.credit_limit || 0) > 0 ? moneyFmt(crmSelectedCustomer.credit_limit) : 'غير محدود';
                document.getElementById('crmCustomerLast').innerText = crmSelectedCustomer.last_purchase_at ? new Date(crmSelectedCustomer.last_purchase_at + 'Z').toLocaleDateString('ar-SA') : '-';
                await loadCrmStatement(id);
            }
            async function loadCrmStatement(id) {
                const res = await fetch(`/api/pos/customers/${id}/statement`);
                const data = await res.json();
                if(!res.ok) throw new Error(data.detail || 'تعذر تحميل كشف الحساب');
                crmLastStatement = data;
                const body = document.getElementById('crmLedgerBody');
                if(!data.items.length) { body.innerHTML = '<tr><td colspan="6" class="p-8 text-center text-slate-400 font-bold">لا توجد حركات على العميل</td></tr>'; return; }
                body.innerHTML = data.items.map(r => `<tr class="hover:bg-slate-50">
                    <td class="p-3 font-mono text-xs text-slate-500">${dateFmt(r.timestamp)}</td>
                    <td class="p-3 font-bold">${safeHtml(r.movement_label || r.movement_type)}</td>
                    <td class="p-3 text-center font-mono text-rose-600 font-bold">${moneyFmt(r.debit)}</td>
                    <td class="p-3 text-center font-mono text-emerald-600 font-bold">${moneyFmt(r.credit)}</td>
                    <td class="p-3 text-center font-mono font-black">${moneyFmt(r.balance_after)}</td>
                    <td class="p-3 text-xs text-slate-500">${safeHtml(r.notes || '-')}</td>
                </tr>`).join('');
            }
            function openCrmCustomerForm(edit = false) {
                document.getElementById('crmCustomerForm').reset();
                document.getElementById('crmCustomerFormActive').checked = true;
                if(edit && crmSelectedCustomer) {
                    document.getElementById('crmCustomerFormTitle').innerText = 'تعديل بيانات العميل';
                    document.getElementById('crmCustomerId').value = crmSelectedCustomer.id;
                    document.getElementById('crmCustomerFormName').value = crmSelectedCustomer.name || '';
                    document.getElementById('crmCustomerFormPhone').value = crmSelectedCustomer.phone || '';
                    document.getElementById('crmCustomerFormLimit').value = crmSelectedCustomer.credit_limit || 0;
                    document.getElementById('crmCustomerFormActive').checked = !!crmSelectedCustomer.is_active;
                } else {
                    document.getElementById('crmCustomerFormTitle').innerText = 'عميل جديد';
                    document.getElementById('crmCustomerId').value = '';
                }
                document.getElementById('crmCustomerFormModal').classList.remove('hidden');
            }
            function closeCrmCustomerForm() { document.getElementById('crmCustomerFormModal').classList.add('hidden'); }
            async function submitCrmCustomerForm(event) {
                event.preventDefault();
                const id = document.getElementById('crmCustomerId').value;
                const payload = {
                    name: document.getElementById('crmCustomerFormName').value.trim(),
                    phone: document.getElementById('crmCustomerFormPhone').value.trim() || null,
                    credit_limit: parseFloat(document.getElementById('crmCustomerFormLimit').value || '0'),
                    is_active: document.getElementById('crmCustomerFormActive').checked
                };
                try {
                    const res = await fetch(id ? `/api/pos/customers/${id}` : '/api/pos/customers', { method: id ? 'PUT' : 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
                    const data = await res.json().catch(()=>({}));
                    if(!res.ok) throw new Error(data.detail || 'فشل حفظ العميل');
                    closeCrmCustomerForm(); showToast('تم حفظ العميل', 'success');
                    await fetchCrmCustomers(document.getElementById('crmCustomerSearch').value.trim());
                    if(id) await selectCrmCustomer(parseInt(id));
                } catch(e) { showToast(e.message, 'error'); }
            }
            async function deleteCrmCustomer() {
                if(!crmSelectedCustomer) return;
                if(!confirm(`تأكيد حذف/إيقاف العميل: ${crmSelectedCustomer.name}؟\nإذا كان للعميل فواتير أو رصيد سيتم إيقافه فقط للحفاظ على الحسابات.`)) return;
                try {
                    const res = await fetch(`/api/pos/customers/${crmSelectedCustomer.id}`, { method: 'DELETE' });
                    const data = await res.json().catch(()=>({}));
                    if(!res.ok) throw new Error(data.detail || 'فشل حذف العميل');
                    showToast(data.message || 'تم تنفيذ العملية', 'success');
                    const oldId = crmSelectedCustomer.id;
                    await fetchCrmCustomers(document.getElementById('crmCustomerSearch').value.trim());
                    const still = crmCustomers.find(c => c.id === oldId);
                    if(still) await selectCrmCustomer(oldId); else { crmSelectedCustomer = null; document.getElementById('crmDetailsPanel').classList.add('hidden'); document.getElementById('crmEmptyState').classList.remove('hidden'); }
                } catch(e) { showToast(e.message, 'error'); }
            }

            function openCustomerPaymentBox() {
                if(!crmSelectedCustomer) return;
                document.getElementById('crmSmallActionTitle').innerText = 'تسجيل سداد من العميل';
                document.getElementById('crmSmallActionType').value = 'payment';
                document.getElementById('crmSmallActionForm').reset();
                document.getElementById('crmSmallPaymentMethodBox').classList.remove('hidden');
                document.getElementById('crmSmallActionModal').classList.remove('hidden');
            }
            function openCustomerOpeningBalanceBox() {
                if(!crmSelectedCustomer) return;
                document.getElementById('crmSmallActionTitle').innerText = 'تسجيل رصيد افتتاحي';
                document.getElementById('crmSmallActionType').value = 'opening';
                document.getElementById('crmSmallActionForm').reset();
                document.getElementById('crmSmallPaymentMethodBox').classList.add('hidden');
                document.getElementById('crmSmallActionModal').classList.remove('hidden');
            }
            function closeCrmSmallAction() { document.getElementById('crmSmallActionModal').classList.add('hidden'); }
            async function submitCrmSmallAction(event) {
                event.preventDefault();
                if(!crmSelectedCustomer) return;
                const type = document.getElementById('crmSmallActionType').value;
                const amount = parseFloat(document.getElementById('crmSmallActionAmount').value || '0');
                const notes = document.getElementById('crmSmallActionNotes').value.trim();
                try {
                    const url = type === 'payment' ? `/api/pos/customers/${crmSelectedCustomer.id}/payments` : `/api/pos/customers/${crmSelectedCustomer.id}/opening-balance`;
                    const payload = type === 'payment' ? {amount, payment_method: document.getElementById('crmSmallActionMethod').value, notes} : {amount, notes};
                    const res = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(payload)});
                    const data = await res.json().catch(()=>({}));
                    if(!res.ok) throw new Error(data.detail || 'فشل تنفيذ العملية');
                    closeCrmSmallAction(); showToast(data.message || 'تمت العملية', 'success');
                    await fetchCrmCustomers(document.getElementById('crmCustomerSearch').value.trim());
                    await selectCrmCustomer(crmSelectedCustomer.id);
                } catch(e) { showToast(e.message, 'error'); }
            }
            function printCustomerStatement() {
                if(!crmLastStatement) { showToast('لا يوجد كشف حساب للطباعة', 'error'); return; }
                const c = crmLastStatement.customer;
                const rows = crmLastStatement.items.map((r, idx) => `<tr>
                    <td class="p-2 border text-center">${idx+1}</td><td class="p-2 border font-mono text-xs">${dateFmt(r.timestamp)}</td><td class="p-2 border font-bold">${safeHtml(r.movement_label)}</td><td class="p-2 border text-center font-mono">${moneyFmt(r.debit)}</td><td class="p-2 border text-center font-mono">${moneyFmt(r.credit)}</td><td class="p-2 border text-center font-mono font-bold">${moneyFmt(r.balance_after)}</td><td class="p-2 border text-xs">${safeHtml(r.notes||'-')}</td>
                </tr>`).join('') || '<tr><td colspan="7" class="p-6 text-center border">لا توجد حركات</td></tr>';
                const html = `<div class="a4-paper"><div class="flex justify-between items-start border-b-2 border-slate-800 pb-4 mb-5"><div><h1 class="text-3xl font-black">كشف حساب عميل</h1><p class="text-slate-500 font-bold mt-1">${safeHtml(c.name)} - ${safeHtml(c.phone || '-')}</p></div><div class="text-left font-mono text-sm">${new Date().toLocaleString('ar-SA')}</div></div>
                <div class="grid grid-cols-3 gap-3 mb-5 text-center"><div class="border rounded-lg p-3"><div class="text-xs text-slate-500 font-bold">الرصيد</div><div class="font-mono font-black text-xl">${moneyFmt(c.balance)}</div></div><div class="border rounded-lg p-3"><div class="text-xs text-slate-500 font-bold">حد الائتمان</div><div class="font-mono font-black text-xl">${Number(c.credit_limit||0)>0?moneyFmt(c.credit_limit):'غير محدود'}</div></div><div class="border rounded-lg p-3"><div class="text-xs text-slate-500 font-bold">عدد الحركات</div><div class="font-mono font-black text-xl">${crmLastStatement.summary.count}</div></div></div>
                <table class="w-full text-sm border-collapse"><thead class="bg-slate-800 text-white"><tr><th class="p-2 border">#</th><th class="p-2 border">التاريخ</th><th class="p-2 border">الحركة</th><th class="p-2 border">مدين</th><th class="p-2 border">دائن</th><th class="p-2 border">الرصيد</th><th class="p-2 border">ملاحظات</th></tr></thead><tbody>${rows}</tbody></table>
                <div class="mt-8 flex justify-between text-xs text-slate-500"><span>توقيع المستلم: __________________</span><span>طبع من نظام نقطة البيع</span></div></div>`;
                const container = document.getElementById('invoiceA4Container');
                container.innerHTML = html; printA4('invoiceA4Container');
            }
            async function fetchInvoiceDocByNumber(num) {
                const n = parseInt(num || document.getElementById('reprintInvoiceNumber').value);
                if(!n) throw new Error('أدخل رقم الفاتورة');
                const res = await fetch(`/api/pos/invoices/reprint/${n}`);
                const data = await res.json();
                if(!res.ok) throw new Error(data.detail || 'الفاتورة غير موجودة');
                return data;
            }
            async function reprintInvoiceFromCrm(mode='a4') {
                try {
                    const data = await fetchInvoiceDocByNumber();
                    if(mode === 'thermal') printInvoiceDocThermal(data); else printInvoiceDocA4(data);
                } catch(e) { showToast(e.message, 'error'); }
            }
            function printInvoiceDocA4(data) {
                const itemsHtml = (data.items || []).map((item, index) => `<tr class="border-b border-slate-300"><td class="p-2 text-center border-l">${index+1}</td><td class="p-2 font-bold border-l">${safeHtml(item.name)}</td><td class="p-2 text-center font-mono border-l">${moneyFmt(item.quantity)}</td><td class="p-2 text-center font-mono border-l">${moneyFmt(item.price)}</td><td class="p-2 text-center font-mono font-bold">${moneyFmt(item.line_total)}</td></tr>`).join('');
                const html = `<div class="a4-paper"><div class="flex justify-between items-start mb-6 border-b-2 border-slate-800 pb-4"><div><h1 class="text-3xl font-black text-slate-800">${safeHtml(data.company || '')}</h1><p class="text-slate-500 font-bold text-sm">${safeHtml(data.header || '')}</p></div><div class="bg-slate-50 p-3 rounded-lg border"><h2 class="text-xl font-black text-teal-600">فاتورة مبيعات</h2><p class="font-bold text-xs mt-2">رقم الفاتورة: <span class="font-mono">${data.invoice_number}</span></p><p class="text-xs mt-1">التاريخ: <span class="font-mono">${dateFmt(data.timestamp)}</span></p></div></div>
                <div class="grid grid-cols-3 gap-4 mb-6"><div class="bg-slate-50 p-3 rounded border text-center"><div class="text-xs text-slate-500 font-bold">العميل</div><div class="font-black">${safeHtml(data.customer_name)}</div></div><div class="bg-slate-50 p-3 rounded border text-center"><div class="text-xs text-slate-500 font-bold">الكاشير</div><div class="font-bold">${safeHtml(data.cashier_name)}</div></div><div class="bg-slate-50 p-3 rounded border text-center"><div class="text-xs text-slate-500 font-bold">الدفع</div><div class="font-bold">${safeHtml(data.payment_method_label)}</div></div></div>
                <table class="w-full text-sm border-collapse border border-slate-300 mb-6"><thead class="bg-slate-800 text-white"><tr><th class="p-2 border">#</th><th class="p-2 border text-right">الصنف</th><th class="p-2 border">الكمية</th><th class="p-2 border">السعر</th><th class="p-2 border">الإجمالي</th></tr></thead><tbody>${itemsHtml}</tbody></table>
                <div class="flex justify-end"><div class="w-[360px] bg-slate-50 rounded-xl border p-4"><div class="flex justify-between font-bold"><span>المجموع الفرعي:</span><span class="font-mono">${moneyFmt(data.subtotal)}</span></div>${Number(data.discount||0)>0?`<div class="flex justify-between font-bold text-orange-600 mt-2"><span>الخصم:</span><span class="font-mono">-${moneyFmt(data.discount)}</span></div>`:''}<div class="border-t mt-3 pt-3 flex justify-between text-xl font-black text-teal-700"><span>الإجمالي:</span><span class="font-mono">${moneyFmt(data.total_amount)}</span></div>${Number(data.due_amount||0)>0?`<div class="flex justify-between font-bold text-rose-600 mt-2"><span>المتبقي:</span><span class="font-mono">${moneyFmt(data.due_amount)}</span></div>`:''}</div></div><div class="mt-6 text-center text-slate-500 text-sm border-t pt-3 font-bold">${safeHtml(data.footer || '')}</div></div>`;
                const container = document.getElementById('invoiceA4Container'); container.innerHTML = html; printA4('invoiceA4Container');
            }
            function printInvoiceDocThermal(data) {
                document.getElementById('rCompany').innerText = data.company || '';
                document.getElementById('rHeader').innerText = data.header || '';
                document.getElementById('rUUID').innerText = data.invoice_number || data.uuid;
                document.getElementById('rDate').innerText = dateFmt(data.timestamp);
                document.getElementById('rCashier').innerText = data.cashier_name || '-';
                document.getElementById('rFooter').innerText = data.footer || '';
                document.getElementById('rItems').innerHTML = (data.items || []).map(i => `<tr><td class="pb-1 text-right truncate max-w-[100px]">${safeHtml(i.name)}</td><td class="text-center font-mono">${moneyFmt(i.quantity)}</td><td class="text-right font-mono">${moneyFmt(i.price)}</td><td class="text-right font-mono">${moneyFmt(i.line_total)}</td></tr>`).join('');
                document.getElementById('rSubTot').innerHTML = `<span>المجموع الفرعي:</span><span class="font-mono">${moneyFmt(data.subtotal)}</span>` + (Number(data.discount||0)>0 ? `<br><span class="text-orange-600">الخصم:</span><span class="text-orange-600 font-mono">-${moneyFmt(data.discount)}</span>` : '');
                document.getElementById('rTot').innerText = moneyFmt(data.total_amount);
                document.getElementById('receiptModal').classList.remove('hidden');
                setTimeout(() => document.getElementById('receiptContent').classList.remove('scale-95'), 50);
            }

            async function fetchSettingsData() { try { const res = await fetch('/api/pos/settings'); const data = await res.json(); if(data.company_name) document.getElementById('set_company').value = data.company_name; if(data.receipt_header) document.getElementById('set_header').value = data.receipt_header; if(data.receipt_footer) document.getElementById('set_footer').value = data.receipt_footer; document.getElementById('set_neg_stock').checked = data.allow_negative_stock; allowNegativeStock = data.allow_negative_stock; } catch(e){} }
            async function saveSettings(e) { e.preventDefault(); const payload = { company_name: document.getElementById('set_company').value, tax_number: '', vat_rate: 0, receipt_header: document.getElementById('set_header').value, receipt_footer: document.getElementById('set_footer').value, allow_negative_stock: document.getElementById('set_neg_stock').checked }; try { const res = await fetch('/api/pos/settings', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); if(res.ok) { showToast('تم حفظ الإعدادات', 'success'); allowNegativeStock = payload.allow_negative_stock; } } catch(e) {} }
            async function fetchUsersData() { try { const res = await fetch('/api/pos/users'); const data = await res.json(); let html = ''; data.forEach(u => { html += `<tr class="hover:bg-slate-50"><td class="p-4 font-bold text-slate-800">${u.name}</td><td class="p-4"><span class="bg-indigo-50 text-indigo-700 text-xs px-3 py-1.5 rounded-lg font-bold shadow-sm">${u.role==='Admin'?'مدير':'كاشير'}</span></td><td class="p-4 text-center"><button class="text-slate-400"><i data-lucide="trash-2" class="w-4 h-4 mx-auto"></i></button></td></tr>`; }); document.getElementById('usersTableBody').innerHTML = html; lucide.createIcons(); } catch(e){} }
            async function saveUser(e) { e.preventDefault(); const payload = { name: document.getElementById('usr_name').value, pin_code: document.getElementById('usr_pin').value, role: document.getElementById('usr_role').value }; try { await fetch('/api/pos/users', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) }); showToast('تم الحفظ', 'success'); fetchUsersData(); document.getElementById('addUserFormContainer').classList.add('hidden'); } catch(e) {} }
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)

# ==========================================
# 8. إعدادات تشغيل السيرفر (Uvicorn / FastAPI)
# ==========================================
def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s: 
        s.bind(('', 0))
        return s.getsockname()[1]

def run_server(port, host: str = "127.0.0.1"):
    new_loop = asyncio.new_event_loop()
    asyncio.set_event_loop(new_loop)
    uvicorn.run(app, host=host, port=port, log_level="warning", access_log=False, log_config=None)

if __name__ == "__main__":
    AVAILABLE_PORT = int(os.environ.get("ERP_PORT", "8000"))
    HOST = os.environ.get("ERP_HOST", "127.0.0.1")
    try: 
        loop = asyncio.get_running_loop()
        is_running = loop.is_running()
    except RuntimeError: 
        is_running = False

    print("💎 Starting Titanium Edition: POS, Returns, Quotations & Accounting ERP...")
    
    if is_running:
        threading.Thread(target=run_server, args=(AVAILABLE_PORT, HOST), daemon=True).start()
        print(f"👉 Link: http://127.0.0.1:{AVAILABLE_PORT} (Running in Background Thread to fix asyncio error)")
    else:
        print(f"👉 Link: http://127.0.0.1:{AVAILABLE_PORT}")
        uvicorn.run(app, host=HOST, port=AVAILABLE_PORT, log_level="warning", access_log=False, log_config=None)