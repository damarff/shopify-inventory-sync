# Shopify Inventory Sync 📦

Real-time inventory synchronization between Shopify stores and local database.

## Features

- 🔄 Real-time sync via webhooks
- ⏰ Scheduled sync (configurable interval)
- 📊 Monitoring dashboard
- 🏪 Multi-store support
- 💾 SQLite database for local storage
- 🐳 Docker support

## Tech Stack

- **Backend**: FastAPI (Python)
- **Database**: SQLite
- **Scheduler**: APScheduler
- **Dashboard**: Vanilla HTML/JS
- **Shopify API**: Admin API 2024-01

## Quick Start

### 1. Get Shopify API Credentials

1. Go to Shopify Admin → Settings → Apps and sales channels
2. Create a private app
3. Enable "Admin API access"
4. Copy the API key and Access token

### 2. Environment Variables

Buat file `.env`:

```bash
SHOPIFY_API_KEY=your-api-key
SHOPIFY_API_SECRET=your-access-token
SHOPIFY_STORE_URL=your-store.myshopify.com
SYNC_INTERVAL_MINUTES=15
```

### 3. Install & Run

```bash
# Install dependencies
pip install -r requirements.txt

# Run the app
python -m app.main
```

### 4. Access Dashboard

Buka `http://localhost:8001/dashboard`

## API Endpoints

- `GET /products` - List all synced products
- `GET /products/{id}` - Get specific product
- `POST /sync` - Trigger manual sync
- `GET /stats` - Get sync statistics
- `POST /inventory/update` - Update inventory quantity
- `GET /logs` - Get sync logs
- `POST /webhook/products` - Shopify webhook endpoint

## Setup Webhooks

Di Shopify Admin, tambahkan webhook:

1. Go to Settings → Notifications → Webhooks
2. Create webhook:
   - Event: Product creation, update, deletion
   - URL: `https://your-domain.com/webhook/products`
   - Format: JSON

## Project Structure

```
shopify-inventory-sync/
├── app/
│   ├── main.py           # FastAPI app
│   ├── api/              # API routes
│   ├── services/         # Business logic
│   └── models/           # Data models
├── dashboard/            # Dashboard files
├── tests/                # Unit tests
├── data/                 # SQLite database
├── requirements.txt
└── README.md
```

## Docker

```bash
docker-compose up -d
```

## How It Works

1. **Initial Sync**: Fetches all products from Shopify
2. **Scheduled Sync**: Runs every N minutes (configurable)
3. **Webhook Updates**: Real-time updates from Shopify
4. **Local Storage**: Stores products in SQLite
5. **Conflict Resolution**: Last-write-wins strategy

## Customization

### Change Sync Interval

Edit `.env`:
```bash
SYNC_INTERVAL_MINUTES=5  # Sync every 5 minutes
```

### Multi-Store Support

Extend `ShopifyClient` class to handle multiple stores:

```python
stores = [
    ShopifyClient("store1.myshopify.com", "key1", "secret1"),
    ShopifyClient("store2.myshopify.com", "key2", "secret2"),
]
```

## License

MIT
