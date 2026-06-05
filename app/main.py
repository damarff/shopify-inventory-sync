"""Shopify Inventory Sync - FastAPI Application"""

import os
import json
import hashlib
from datetime import datetime
from pathlib import Path
from typing import Optional
from contextlib import asynccontextmanager

import httpx
import aiosqlite
from fastapi import FastAPI, HTTPException, BackgroundTasks, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from dotenv import load_dotenv
from apscheduler.schedulers.asyncio import AsyncIOScheduler

load_dotenv()

# Config
SHOPIFY_API_KEY = os.getenv("SHOPIFY_API_KEY", "")
SHOPIFY_API_SECRET = os.getenv("SHOPIFY_API_SECRET", "")
SHOPIFY_STORE_URL = os.getenv("SHOPIFY_STORE_URL", "")  # e.g., "your-store.myshopify.com"
DB_PATH = Path(__file__).parent.parent / "data" / "inventory.db"
SYNC_INTERVAL_MINUTES = int(os.getenv("SYNC_INTERVAL_MINUTES", "15"))

# Models
class Product(BaseModel):
    shopify_id: str
    title: str
    sku: Optional[str] = None
    price: float
    inventory_quantity: int
    inventory_item_id: Optional[str] = None
    variant_id: Optional[str] = None
    
class SyncStatus(BaseModel):
    last_sync: Optional[str] = None
    total_products: int = 0
    synced_products: int = 0
    pending_changes: int = 0
    errors: list[str] = []

class WebhookPayload(BaseModel):
    topic: str
    shop_domain: str
    body: dict

# Database
async def init_db():
    """Initialize SQLite database."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS products (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                shopify_id TEXT UNIQUE NOT NULL,
                title TEXT NOT NULL,
                sku TEXT,
                price REAL,
                inventory_quantity INTEGER,
                inventory_item_id TEXT,
                variant_id TEXT,
                last_synced TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                hash TEXT
            )
        """)
        
        await db.execute("""
            CREATE TABLE IF NOT EXISTS sync_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sync_type TEXT,
                status TEXT,
                products_synced INTEGER DEFAULT 0,
                errors TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        await db.execute("""
            CREATE TABLE IF NOT EXISTS pending_changes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                shopify_id TEXT NOT NULL,
                field TEXT NOT NULL,
                old_value TEXT,
                new_value TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        await db.commit()

async def save_product(product: Product, db: aiosqlite.Connection):
    """Save or update product in database."""
    # Calculate hash for change detection
    product_hash = hashlib.md5(json.dumps({
        "price": product.price,
        "inventory_quantity": product.inventory_quantity
    }).encode()).hexdigest()
    
    await db.execute("""
        INSERT INTO products (shopify_id, title, sku, price, inventory_quantity, 
                            inventory_item_id, variant_id, hash)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(shopify_id) DO UPDATE SET
            title = excluded.title,
            price = excluded.price,
            inventory_quantity = excluded.inventory_quantity,
            hash = excluded.hash,
            last_synced = CURRENT_TIMESTAMP
    """, (
        product.shopify_id, product.title, product.sku,
        product.price, product.inventory_quantity,
        product.inventory_item_id, product.variant_id, product_hash
    ))

async def get_products(db: aiosqlite.Connection) -> list[dict]:
    """Get all products from database."""
    db.row_factory = aiosqlite.Row
    cursor = await db.execute("SELECT * FROM products ORDER BY title")
    return [dict(row) for row in await cursor.fetchall()]

async def get_sync_stats(db: aiosqlite.Connection) -> dict:
    """Get sync statistics."""
    cursor = await db.execute("SELECT COUNT(*) FROM products")
    total = (await cursor.fetchone())[0]
    
    cursor = await db.execute("SELECT MAX(last_synced) FROM products")
    last_sync = (await cursor.fetchone())[0]
    
    cursor = await db.execute("SELECT COUNT(*) FROM pending_changes")
    pending = (await cursor.fetchone())[0]
    
    return {
        "total_products": total,
        "last_sync": last_sync,
        "pending_changes": pending
    }

# Shopify API
class ShopifyClient:
    def __init__(self, store_url: str, api_key: str, api_secret: str):
        self.store_url = store_url
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = f"https://{store_url}/admin/api/2024-01"
        self.headers = {
            "X-Shopify-Access-Token": api_secret,
            "Content-Type": "application/json"
        }
    
    async def get_products(self, limit: int = 250) -> list[dict]:
        """Fetch products from Shopify."""
        products = []
        url = f"{self.base_url}/products.json?limit={limit}"
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            while url:
                try:
                    response = await client.get(url, headers=self.headers)
                    if response.status_code == 200:
                        data = response.json()
                        products.extend(data.get("products", []))
                        # Check for pagination
                        link_header = response.headers.get("link", "")
                        url = self._get_next_page_url(link_header)
                    else:
                        print(f"Shopify API error: {response.status_code}")
                        break
                except Exception as e:
                    print(f"Shopify API exception: {e}")
                    break
        
        return products
    
    async def update_inventory(self, inventory_item_id: str, location_id: str, quantity: int) -> bool:
        """Update inventory for a specific item."""
        url = f"{self.base_url}/inventory_levels/set.json"
        payload = {
            "location_id": location_id,
            "inventory_item_id": inventory_item_id,
            "available": quantity
        }
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                response = await client.post(url, headers=self.headers, json=payload)
                return response.status_code == 200
            except Exception as e:
                print(f"Inventory update error: {e}")
                return False
    
    async def get_locations(self) -> list[dict]:
        """Get store locations."""
        url = f"{self.base_url}/locations.json"
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                response = await client.get(url, headers=self.headers)
                if response.status_code == 200:
                    return response.json().get("locations", [])
            except Exception as e:
                print(f"Locations error: {e}")
        return []
    
    def _get_next_page_url(self, link_header: str) -> Optional[str]:
        """Extract next page URL from Link header."""
        if not link_header:
            return None
        parts = link_header.split(",")
        for part in parts:
            if 'rel="next"' in part:
                url = part.split(";")[0].strip()[1:-1]
                return url
        return None

# Sync Engine
async def sync_products(shopify_client: ShopifyClient):
    """Sync products from Shopify to local database."""
    print(f"🔄 Starting sync at {datetime.now()}")
    
    try:
        # Get products from Shopify
        shopify_products = await shopify_client.get_products()
        print(f"📦 Fetched {len(shopify_products)} products from Shopify")
        
        async with aiosqlite.connect(DB_PATH) as db:
            synced = 0
            for product in shopify_products:
                for variant in product.get("variants", []):
                    p = Product(
                        shopify_id=str(variant["id"]),
                        title=product["title"],
                        sku=variant.get("sku"),
                        price=float(variant.get("price", 0)),
                        inventory_quantity=variant.get("inventory_quantity", 0),
                        inventory_item_id=str(variant.get("inventory_item_id", "")),
                        variant_id=str(variant["id"])
                    )
                    await save_product(p, db)
                    synced += 1
            
            await db.commit()
            
            # Log sync
            await db.execute(
                "INSERT INTO sync_logs (sync_type, status, products_synced) VALUES (?, ?, ?)",
                ("full", "success", synced)
            )
            await db.commit()
            
            print(f"✅ Synced {synced} products")
            
    except Exception as e:
        print(f"❌ Sync error: {e}")
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO sync_logs (sync_type, status, errors) VALUES (?, ?, ?)",
                ("full", "error", str(e))
            )
            await db.commit()

# Scheduler
scheduler = AsyncIOScheduler()

# FastAPI App
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    # Startup
    await init_db()
    print("✅ Database initialized")
    
    # Start scheduler
    scheduler.add_job(
        lambda: sync_products(ShopifyClient(SHOPIFY_STORE_URL, SHOPIFY_API_KEY, SHOPIFY_API_SECRET)),
        'interval',
        minutes=SYNC_INTERVAL_MINUTES,
        id='inventory_sync'
    )
    scheduler.start()
    print(f"⏰ Scheduler started (every {SYNC_INTERVAL_MINUTES} minutes)")
    
    yield
    
    # Shutdown
    scheduler.shutdown()
    print("👋 Scheduler stopped")

app = FastAPI(title="Shopify Inventory Sync", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# API Routes
@app.get("/")
async def root():
    return {"message": "Shopify Inventory Sync API", "version": "1.0.0"}

@app.get("/products")
async def list_products():
    """List all synced products."""
    async with aiosqlite.connect(DB_PATH) as db:
        products = await get_products(db)
        return {"products": products, "total": len(products)}

@app.get("/products/{shopify_id}")
async def get_product(shopify_id: str):
    """Get specific product."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM products WHERE shopify_id = ?", (shopify_id,))
        row = await cursor.fetchone()
        if row:
            return dict(row)
        raise HTTPException(status_code=404, detail="Product not found")

@app.post("/sync")
async def trigger_sync(background_tasks: BackgroundTasks):
    """Manually trigger a sync."""
    client = ShopifyClient(SHOPIFY_STORE_URL, SHOPIFY_API_KEY, SHOPIFY_API_SECRET)
    background_tasks.add_task(sync_products, client)
    return {"message": "Sync started", "status": "pending"}

@app.get("/stats")
async def get_stats():
    """Get sync statistics."""
    async with aiosqlite.connect(DB_PATH) as db:
        stats = await get_sync_stats(db)
        
        # Get recent logs
        cursor = await db.execute(
            "SELECT * FROM sync_logs ORDER BY created_at DESC LIMIT 10"
        )
        db.row_factory = aiosqlite.Row
        logs = [dict(row) for row in await cursor.fetchall()]
        
        return {**stats, "recent_logs": logs}

@app.post("/webhook/products")
async def webhook_products(request: Request):
    """Handle Shopify product webhooks."""
    body = await request.json()
    
    # Verify webhook (in production, verify HMAC)
    # topic = request.headers.get("X-Shopify-Topic")
    # shop_domain = request.headers.get("X-Shopify-Shop-Domain")
    
    async with aiosqlite.connect(DB_PATH) as db:
        for product in body.get("products", [body]):
            for variant in product.get("variants", []):
                p = Product(
                    shopify_id=str(variant["id"]),
                    title=product["title"],
                    sku=variant.get("sku"),
                    price=float(variant.get("price", 0)),
                    inventory_quantity=variant.get("inventory_quantity", 0),
                    inventory_item_id=str(variant.get("inventory_item_id", "")),
                    variant_id=str(variant["id"])
                )
                await save_product(p, db)
        await db.commit()
    
    return {"status": "ok"}

@app.post("/inventory/update")
async def update_inventory(shopify_id: str, quantity: int):
    """Update inventory for a product."""
    client = ShopifyClient(SHOPIFY_STORE_URL, SHOPIFY_API_KEY, SHOPIFY_API_SECRET)
    
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT inventory_item_id FROM products WHERE shopify_id = ?",
            (shopify_id,)
        )
        row = await cursor.fetchone()
        
        if not row:
            raise HTTPException(status_code=404, detail="Product not found")
        
        # Get first location
        locations = await client.get_locations()
        if not locations:
            raise HTTPException(status_code=400, detail="No locations found")
        
        location_id = locations[0]["id"]
        inventory_item_id = row["inventory_item_id"]
        
        success = await client.update_inventory(inventory_item_id, location_id, quantity)
        
        if success:
            # Update local database
            await db.execute(
                "UPDATE products SET inventory_quantity = ? WHERE shopify_id = ?",
                (quantity, shopify_id)
            )
            await db.commit()
            return {"status": "updated", "shopify_id": shopify_id, "quantity": quantity}
        else:
            raise HTTPException(status_code=500, detail="Failed to update inventory")

@app.get("/logs")
async def get_logs(limit: int = 50):
    """Get sync logs."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM sync_logs ORDER BY created_at DESC LIMIT ?",
            (limit,)
        )
        logs = [dict(row) for row in await cursor.fetchall()]
        return {"logs": logs}

# Dashboard
@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    """Simple monitoring dashboard."""
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Shopify Inventory Sync Dashboard</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f5f5; color: #333; }
        .container { max-width: 1200px; margin: 0 auto; padding: 20px; }
        header { background: #96bf48; color: white; padding: 20px; border-radius: 10px; margin-bottom: 20px; }
        header h1 { font-size: 24px; }
        .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 15px; margin-bottom: 20px; }
        .stat-card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); text-align: center; }
        .stat-card .number { font-size: 32px; font-weight: bold; color: #96bf48; }
        .stat-card .label { color: #666; margin-top: 5px; }
        .card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 20px; }
        .card h2 { margin-bottom: 15px; color: #333; }
        table { width: 100%; border-collapse: collapse; }
        th, td { padding: 12px; text-align: left; border-bottom: 1px solid #eee; }
        th { background: #f9f9f9; font-weight: 600; }
        .btn { background: #96bf48; color: white; border: none; padding: 10px 20px; border-radius: 5px; cursor: pointer; font-size: 14px; }
        .btn:hover { background: #7da33e; }
        .btn:disabled { background: #ccc; cursor: not-allowed; }
        .status { padding: 4px 8px; border-radius: 4px; font-size: 12px; }
        .status.success { background: #d4edda; color: #155724; }
        .status.error { background: #f8d7da; color: #721c24; }
        .loading { text-align: center; padding: 40px; color: #666; }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>📦 Shopify Inventory Sync</h1>
            <p>Monitor and manage your inventory synchronization</p>
        </header>
        
        <div class="stats-grid">
            <div class="stat-card">
                <div class="number" id="total-products">-</div>
                <div class="label">Total Products</div>
            </div>
            <div class="stat-card">
                <div class="number" id="last-sync">-</div>
                <div class="label">Last Sync</div>
            </div>
            <div class="stat-card">
                <div class="number" id="pending-changes">-</div>
                <div class="label">Pending Changes</div>
            </div>
        </div>
        
        <div class="card">
            <h2>Products</h2>
            <button class="btn" onclick="triggerSync()" id="sync-btn">🔄 Sync Now</button>
            <div id="products-list" class="loading">Loading...</div>
        </div>
        
        <div class="card">
            <h2>Sync Logs</h2>
            <div id="logs-list" class="loading">Loading...</div>
        </div>
    </div>
    
    <script>
        const API_URL = '';
        
        async function loadStats() {
            try {
                const res = await fetch(`${API_URL}/stats`);
                const data = await res.json();
                document.getElementById('total-products').textContent = data.total_products;
                document.getElementById('last-sync').textContent = data.last_sync ? new Date(data.last_sync).toLocaleString() : 'Never';
                document.getElementById('pending-changes').textContent = data.pending_changes;
            } catch (e) {
                console.error('Stats error:', e);
            }
        }
        
        async function loadProducts() {
            try {
                const res = await fetch(`${API_URL}/products`);
                const data = await res.json();
                const list = document.getElementById('products-list');
                
                if (data.products.length === 0) {
                    list.innerHTML = '<p>No products synced yet. Click "Sync Now" to start.</p>';
                    return;
                }
                
                list.innerHTML = `
                    <table>
                        <thead>
                            <tr>
                                <th>Title</th>
                                <th>SKU</th>
                                <th>Price</th>
                                <th>Stock</th>
                                <th>Last Synced</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${data.products.slice(0, 20).map(p => `
                                <tr>
                                    <td>${p.title}</td>
                                    <td>${p.sku || '-'}</td>
                                    <td>$${p.price}</td>
                                    <td>${p.inventory_quantity}</td>
                                    <td>${new Date(p.last_synced).toLocaleString()}</td>
                                </tr>
                            `).join('')}
                        </tbody>
                    </table>
                `;
            } catch (e) {
                console.error('Products error:', e);
            }
        }
        
        async function loadLogs() {
            try {
                const res = await fetch(`${API_URL}/logs`);
                const data = await res.json();
                const list = document.getElementById('logs-list');
                
                if (data.logs.length === 0) {
                    list.innerHTML = '<p>No sync logs yet.</p>';
                    return;
                }
                
                list.innerHTML = `
                    <table>
                        <thead>
                            <tr>
                                <th>Time</th>
                                <th>Type</th>
                                <th>Status</th>
                                <th>Products</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${data.logs.map(log => `
                                <tr>
                                    <td>${new Date(log.created_at).toLocaleString()}</td>
                                    <td>${log.sync_type}</td>
                                    <td><span class="status ${log.status}">${log.status}</span></td>
                                    <td>${log.products_synced}</td>
                                </tr>
                            `).join('')}
                        </tbody>
                    </table>
                `;
            } catch (e) {
                console.error('Logs error:', e);
            }
        }
        
        async function triggerSync() {
            const btn = document.getElementById('sync-btn');
            btn.disabled = true;
            btn.textContent = '⏳ Syncing...';
            
            try {
                await fetch(`${API_URL}/sync`, { method: 'POST' });
                setTimeout(() => {
                    loadStats();
                    loadProducts();
                    loadLogs();
                    btn.disabled = false;
                    btn.textContent = '🔄 Sync Now';
                }, 2000);
            } catch (e) {
                console.error('Sync error:', e);
                btn.disabled = false;
                btn.textContent = '🔄 Sync Now';
            }
        }
        
        // Initial load
        loadStats();
        loadProducts();
        loadLogs();
        
        // Auto refresh
        setInterval(loadStats, 30000);
    </script>
</body>
</html>
"""

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)
