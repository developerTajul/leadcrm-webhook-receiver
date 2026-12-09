require('dotenv').config();
const express = require('express');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const cron = require('node-cron');
const cors = require('cors');
const { BigQuery } = require('@google-cloud/bigquery');

const app = express();
const PORT = process.env.PORT || 3000;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;
const WP_EXPORT_URL = process.env.WP_EXPORT_URL;
const WP_EXPORT_TOKEN = process.env.WP_EXPORT_TOKEN;

const projectId = process.env.GCP_PROJECT_ID || 'smart-amplifier-145510';
const datasetId = process.env.BQ_DATASET || 'crm_analytics';
const tableId = process.env.BQ_TABLE || 'leads';

if (!WEBHOOK_SECRET) {
    console.warn('⚠️ [Security Warning] WEBHOOK_SECRET is not set in environment variables.');
}

// BigQuery authentication: supports Env vars (Render), local keyfile, and Cloud Run ADC
const bigqueryOptions = { projectId };
const localKeyPath = path.join(__dirname, 'gcp-key.json');

if (process.env.GCP_CLIENT_EMAIL && process.env.GCP_PRIVATE_KEY) {
    bigqueryOptions.credentials = {
        client_email: process.env.GCP_CLIENT_EMAIL,
        private_key: process.env.GCP_PRIVATE_KEY.replace(/\\n/g, '\n')
    };
} else if (fs.existsSync(localKeyPath)) {
    bigqueryOptions.keyFilename = localKeyPath;
}

const bigquery = new BigQuery(bigqueryOptions);

// Parse JSON payloads while retaining raw body buffer for HMAC signature verification
app.use(express.json({
    verify: (req, res, buf) => {
        req.rawBody = buf.toString('utf8');
    }
}));

// Enable CORS for the React Client Portal
app.use(cors({
    origin: process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(',') : '*'
}));

let isSyncing = false;

/**
 * 1. Atomic batch upsert into BigQuery via single MERGE statement (avoids streaming buffer locks)
 */
async function upsertBatchToBigQuery(leadsBatch) {
    if (!leadsBatch || leadsBatch.length === 0) return 0;

    const query = `
        MERGE \`${projectId}.${datasetId}.${tableId}\` T
        USING UNNEST(@rows) AS S
        ON T.lead_id = S.lead_id
        WHEN MATCHED THEN
            UPDATE SET
                status = S.status,
                source = S.source,
                utm_source = S.utm_source,
                utm_medium = S.utm_medium,
                budget = S.budget,
                updated_at = TIMESTAMP(S.updated_at)
        WHEN NOT MATCHED THEN
            INSERT (lead_id, status, source, utm_source, utm_medium, budget, created_at, updated_at)
            VALUES (S.lead_id, S.status, S.source, S.utm_source, S.utm_medium, S.budget, TIMESTAMP(S.created_at), TIMESTAMP(S.updated_at))
    `;

    const formattedRows = leadsBatch.map(item => ({
        lead_id: Number(item.lead_id),
        status: String(item.status || 'new'),
        source: String(item.source || 'unknown'),
        utm_source: String(item.utm_source || 'direct'),
        utm_medium: String(item.utm_medium || 'none'),
        budget: Number(item.budget || 0),
        created_at: item.created_at,
        updated_at: item.updated_at
    }));

    await bigquery.query({
        query,
        params: { rows: formattedRows }
    });

    return formattedRows.length;
}

/**
 * 2. Retrieve the latest (updated_at, lead_id) high-water mark cursor from BigQuery
 */
async function getLastSyncCursor() {
    const query = `
        SELECT
            FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', updated_at) AS updated_since,
            lead_id AS last_id
        FROM \`${projectId}.${datasetId}.${tableId}\`
        WHERE updated_at IS NOT NULL
        ORDER BY updated_at DESC, lead_id DESC
        LIMIT 1
    `;

    const [rows] = await bigquery.query({ query });
    if (rows.length > 0 && rows[0].updated_since) {
        return {
            updated_since: rows[0].updated_since,
            last_id: Number(rows[0].last_id || 0)
        };
    }

    return { updated_since: '1970-01-01T00:00:00Z', last_id: 0 };
}

/**
 * 3. Incremental cursor-based batch synchronization engine from WordPress to BigQuery
 */
async function syncLeadsFromWordPress() {
    if (isSyncing) {
        console.log('⏳ [Sync Skipped] Another synchronization job is already in progress.');
        return { skipped: true, reason: 'Sync already in progress' };
    }

    if (!WP_EXPORT_URL || !WP_EXPORT_TOKEN) {
        throw new Error('WP_EXPORT_URL or WP_EXPORT_TOKEN is missing in environment variables');
    }

    isSyncing = true;
    try {
        let cursor = await getLastSyncCursor();
        let totalSynced = 0;
        let hasMore = true;

        while (hasMore) {
            const url = new URL(WP_EXPORT_URL);
            url.searchParams.set('updated_since', cursor.updated_since);
            url.searchParams.set('last_id', String(cursor.last_id));
            url.searchParams.set('limit', '200');

            const response = await fetch(url.toString(), {
                method: 'GET',
                headers: {
                    'Authorization': `Bearer ${WP_EXPORT_TOKEN}`,
                    'Accept': 'application/json',
                    'Cache-Control': 'no-cache'
                }
            });

            if (!response.ok) {
                const errText = await response.text();
                throw new Error(`WordPress API Error (${response.status}): ${errText}`);
            }

            const payload = await response.json();
            const leads = Array.isArray(payload.leads) ? payload.leads : [];

            if (leads.length > 0) {
                const mergedCount = await upsertBatchToBigQuery(leads);
                totalSynced += mergedCount;
            }

            hasMore = Boolean(payload.has_more) && Boolean(payload.next_cursor);
            if (hasMore) {
                cursor = payload.next_cursor;
            }
        }

        console.log(`🕒 [BigQuery Sync Complete] Merged ${totalSynced} leads.`);
        return { synced: totalSynced, last_cursor: cursor };
    } finally {
        isSyncing = false;
    }
}

/**
 * 4. Service health check endpoint
 */
app.get('/', (req, res) => {
    res.status(200).json({
        service: 'Lead CRM BigQuery Analytics Pipeline',
        status: 'online',
        endpoints: {
            manual_sync: 'POST /sync/trigger',
            realtime_webhook: 'POST /webhook',
            overview_report: 'GET /api/reports/overview?days=30'
        }
    });
});

/**
 * 5. Real-time HMAC-SHA256 verified webhook receiver
 */
app.post('/webhook', async (req, res) => {
    if (!WEBHOOK_SECRET) {
        return res.status(500).json({ error: 'Server webhook secret not configured' });
    }

    const signatureHeader = req.headers['x-ailgc-signature'] || '';
    const deliveryId = req.headers['x-ailgc-delivery'] || 'unknown';

    if (!req.rawBody) {
        return res.status(400).json({ error: 'Empty request body' });
    }

    const expectedSignature = 'sha256=' + crypto
        .createHmac('sha256', WEBHOOK_SECRET)
        .update(req.rawBody)
        .digest('hex');

    const isValid = signatureHeader.length === expectedSignature.length &&
        crypto.timingSafeEqual(Buffer.from(signatureHeader), Buffer.from(expectedSignature));

    if (!isValid) {
        return res.status(401).json({ error: 'Invalid webhook signature' });
    }

    const { event, lead, meta } = req.body;

    try {
        await upsertBatchToBigQuery([{
            lead_id: lead?.id,
            status: lead?.status || 'new',
            source: lead?.source || meta?.source || 'chatbot',
            utm_source: meta?.attribution?.first_touch?.utm_source || 'direct',
            utm_medium: meta?.attribution?.first_touch?.utm_medium || 'none',
            budget: meta?.deal_amount || lead?.budget || 0,
            created_at: lead?.created_at || new Date().toISOString(),
            updated_at: lead?.updated_at || new Date().toISOString()
        }]);

        console.log(`✅ [Webhook Upserted] Lead ID: ${lead?.id} | Event: ${event} | Delivery: ${deliveryId}`);
        return res.status(200).json({ status: 'synced_to_bigquery', delivery_id: deliveryId });
    } catch (err) {
        console.error('❌ [Webhook BigQuery Error]:', err.message || err);
        return res.status(500).json({ error: 'Failed to sync with BigQuery' });
    }
});

/**
 * 6. On-demand manual sync trigger endpoint (secured via Bearer token)
 */
app.post('/sync/trigger', async (req, res) => {
    if (!WEBHOOK_SECRET) {
        return res.status(500).json({ error: 'Server secret not configured' });
    }

    const authHeader = req.headers['authorization'] || '';
    if (authHeader !== `Bearer ${WEBHOOK_SECRET}`) {
        return res.status(401).json({ error: 'Unauthorized trigger request' });
    }

    try {
        const result = await syncLeadsFromWordPress();
        return res.status(200).json({ status: 'success', ...result });
    } catch (err) {
        console.error('❌ [Manual Sync Error]:', err.message);
        return res.status(500).json({ error: err.message });
    }
});

/**
 * 7. Reporting API endpoint for React Client Portal (KPIs, CPL, and ROAS)
 */
app.get('/api/reports/overview', async (req, res) => {
    try {
        const rawDays = parseInt(req.query.days, 10) || 30;
        const days = Math.min(Math.max(rawDays, 1), 365);

        const query = `
            WITH spend_by_channel AS (
                SELECT
                    LOWER(TRIM(platform)) AS channel,
                    SUM(impressions) AS total_impressions,
                    SUM(clicks) AS total_clicks,
                    ROUND(SUM(spend_amount), 2) AS total_spend
                FROM \`${projectId}.${datasetId}.ad_spend\`
                WHERE spend_date >= DATE_SUB(CURRENT_DATE(), INTERVAL @days DAY)
                GROUP BY channel
            ),
            leads_by_channel AS (
                SELECT
                    COALESCE(NULLIF(LOWER(TRIM(utm_source)), ''), 'direct') AS channel,
                    COUNT(lead_id) AS total_leads,
                    COUNTIF(LOWER(status) = 'won') AS won_deals,
                    ROUND(SUM(IF(LOWER(status) = 'won', COALESCE(budget, 0), 0)), 2) AS total_revenue
                FROM \`${projectId}.${datasetId}.${tableId}\`
                WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL @days DAY)
                GROUP BY channel
            )
            SELECT
                COALESCE(s.channel, l.channel) AS channel,
                COALESCE(s.total_impressions, 0) AS impressions,
                COALESCE(s.total_clicks, 0) AS clicks,
                CAST(COALESCE(s.total_spend, 0) AS FLOAT64) AS ad_spend,
                COALESCE(l.total_leads, 0) AS total_leads,
                COALESCE(l.won_deals, 0) AS won_deals,
                CAST(COALESCE(l.total_revenue, 0) AS FLOAT64) AS revenue,
                CAST(ROUND(SAFE_DIVIDE(s.total_spend, l.total_leads), 2) AS FLOAT64) AS cpl,
                CAST(ROUND(SAFE_DIVIDE(l.total_revenue, s.total_spend), 2) AS FLOAT64) AS roas
            FROM spend_by_channel s
            FULL OUTER JOIN leads_by_channel l
                ON s.channel = l.channel
            ORDER BY revenue DESC, ad_spend DESC
        `;

        const [rows] = await bigquery.query({
            query,
            params: { days }
        });

        const summary = rows.reduce(
            (acc, row) => {
                acc.total_spend += Number(row.ad_spend || 0);
                acc.total_leads += Number(row.total_leads || 0);
                acc.won_deals += Number(row.won_deals || 0);
                acc.total_revenue += Number(row.revenue || 0);
                return acc;
            },
            { total_spend: 0, total_leads: 0, won_deals: 0, total_revenue: 0 }
        );

        summary.total_spend = Number(summary.total_spend.toFixed(2));
        summary.total_revenue = Number(summary.total_revenue.toFixed(2));
        summary.overall_cpl = summary.total_leads > 0
            ? Number((summary.total_spend / summary.total_leads).toFixed(2))
            : 0;
        summary.overall_roas = summary.total_spend > 0
            ? Number((summary.total_revenue / summary.total_spend).toFixed(2))
            : 0;

        return res.status(200).json({
            success: true,
            period_days: days,
            last_synced: new Date().toISOString(),
            summary,
            channels: rows
        });
    } catch (error) {
        console.error('❌ [Report Overview Error]:', error.message || error);
        return res.status(500).json({
            success: false,
            message: 'Failed to fetch analytics report from BigQuery'
        });
    }
});

// Scheduled incremental sync (currently set to run every 12 hours; adjust cron expression as needed)
cron.schedule('0 */12 * * *', async () => {
    try {
        await syncLeadsFromWordPress();
    } catch (err) {
        console.error('❌ [Cron Sync Error]:', err.message);
    }
});

app.listen(PORT, () => {
    console.log(`🚀 Lead CRM BigQuery Pipeline running on port ${PORT}`);
});
