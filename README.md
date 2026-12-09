# Lead CRM BigQuery Analytics & Webhook Pipeline

A lightweight, fault-tolerant Node.js ingestion middleware that bridges operational WordPress CRM data with **Google BigQuery** for marketing attribution and revenue analytics.

**Live Health Endpoint:** `https://leadcrm-webhook-receiver.onrender.com`

---

## Architecture Overview

To prevent heavy analytical queries from impacting WordPress's transactional MySQL database, this service decouples data collection from reporting:

```text
WordPress (Lead CRM Plugin) ──┬──► [ Real-time Webhook (POST /webhook) ] ───────┐
HubSpot CRM Deal Updates ─────┘         (HMAC-SHA256 Verified)                  │
                                                                                ▼
WordPress REST Export API  ───────► [ Incremental Sync (POST /sync/trigger) ] ──► Google BigQuery
  (Composite Cursor Pagination)         (Hourly Cron + On-Demand)                 (Single-Query MERGE)
```

### Key Engineering Decisions

* **Zero Streaming-Buffer Locks (`MERGE` via `UNNEST`):** Instead of using BigQuery's streaming insert API (which locks rows from updates for up to 90 minutes), batches are ingested via a single atomic SQL `MERGE` statement. When a deal status changes to `won` or its value updates in HubSpot, BigQuery reflects the update immediately.
* **Idempotent Incremental Sync:** Queries BigQuery for the latest `(updated_at, lead_id)` high-water mark cursor before polling WordPress. Repeated triggers or network retries never create duplicate records.
* **Cryptographic Webhook Verification:** Validates incoming real-time payloads using `HMAC-SHA256` signatures (`X-Ailgc-Signature`) with constant-time buffer comparison (`crypto.timingSafeEqual`).

---

## API Endpoints

| Method | Endpoint | Auth | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/` | Public | Service health check and available endpoints overview. |
| `POST` | `/sync/trigger` | `Bearer <WEBHOOK_SECRET>` | Manually triggers incremental cursor-based sync from WordPress to BigQuery. |
| `POST` | `/webhook` | `X-Ailgc-Signature` (HMAC) | Ingests and upserts single real-time lead or deal events. |

### Example: Manual Sync Request

```bash
curl -X POST https://leadcrm-webhook-receiver.onrender.com/sync/trigger \
  -H "Authorization: Bearer YOUR_WEBHOOK_SECRET"
```

**Sample Response:**
```json
{
  "status": "success",
  "synced": 1,
  "last_cursor": {
    "updated_since": "2026-12-08T04:04:05Z",
    "last_id": 6
  }
}
```

---

## Local Setup & Environment Variables

1. Clone the repository and install dependencies:
   ```bash
   git clone https://github.com/developerTajul/leadcrm-webhook-receiver.git
   cd leadcrm-webhook-receiver
   npm install
   ```

2. Create a `.env` file in the root directory:
   ```env
   PORT=3000
   WEBHOOK_SECRET=your_shared_secret
   GCP_PROJECT_ID=your-gcp-project-id
   BQ_DATASET=crm_analytics
   BQ_TABLE=leads
   WP_EXPORT_URL=https://your-wordpress-site.com/wp-json/lead-crm/v1/export/leads
   WP_EXPORT_TOKEN=your_wp_bearer_token

   # Required for cloud hosting (Render/Cloud Run); locally falls back to ./gcp-key.json
   GCP_CLIENT_EMAIL=service-account@project.iam.gserviceaccount.com
   GCP_PRIVATE_KEY="-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----\n"
   ```

3. Start the server:
   ```bash
   npm start
   ```