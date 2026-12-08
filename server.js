require('dotenv').config();
const express = require('express');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const cron = require('node-cron');
const { BigQuery } = require('@google-cloud/bigquery');

const app = express();
const PORT = process.env.PORT || 3000;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'ailgc_secret_key_2026';
const WP_EXPORT_URL = process.env.WP_EXPORT_URL;
const WP_EXPORT_TOKEN = process.env.WP_EXPORT_TOKEN;

const projectId = process.env.GCP_PROJECT_ID || 'smart-amplifier-145510';
const datasetId = process.env.BQ_DATASET || 'crm_analytics';
const tableId = process.env.BQ_TABLE || 'leads';

// BigQuery কানেকশন: Render (Env), Local (gcp-key.json), এবং Cloud Run (IAM ADC) সাপোর্ট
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
// উপরের দুটি না থাকলে Cloud Run-এর সংযুক্ত Service Account (ADC) স্বয়ংক্রিয়ভাবে ব্যবহৃত হবে

const bigquery = new BigQuery(bigqueryOptions);

app.use(express.json({
    verify: (req, res, buf) => {
        req.rawBody = buf.toString('utf8');
    }
}));

/**
 * ১. এক সিঙ্গেল MERGE কুয়েরিতে পুরো ব্যাচ BigQuery-তে Upsert করা (Streaming Buffer এড়িয়ে)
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
 * ২. BigQuery থেকে সর্বশেষ (updated_at, lead_id) High-Water Mark কার্সর বের করা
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
 * ৩. WordPress থেকে Incremental ব্যাচ টেনে BigQuery-তে সিঙ্ক করার মূল ইঞ্জিন
 */
async function syncLeadsFromWordPress() {
    if (!WP_EXPORT_URL || !WP_EXPORT_TOKEN) {
        throw new Error('WP_EXPORT_URL or WP_EXPORT_TOKEN is missing in environment variables');
    }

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
}

/**
 * ৪. লাইভ সার্ভার স্ট্যাটাস চেক
 */
app.get('/', (req, res) => {
    res.status(200).json({
        service: 'Lead CRM BigQuery Analytics Pipeline',
        status: 'online',
        endpoints: {
            manual_sync: 'POST /sync/trigger',
            realtime_webhook: 'POST /webhook'
        }
    });
});

/**
 * ৫. Real-time Webhook Receiver (ইনস্ট্যান্ট পুশ সাপোর্টের জন্য)
 */
app.post('/webhook', async (req, res) => {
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
 * ৬. ম্যানুয়াল সিঙ্ক ট্রিগার এন্ডপয়েন্ট (টেস্টিং ও অন-ডিমান্ড ডেমোর জন্য)
 */
app.post('/sync/trigger', async (req, res) => {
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

// প্রতি ঘণ্টার ০ মিনিটে অটোমেটিক সিঙ্ক চলবে
cron.schedule('0 * * * *', async () => {
    try {
        await syncLeadsFromWordPress();
    } catch (err) {
        console.error('❌ [Cron Sync Error]:', err.message);
    }
});

app.listen(PORT, () => {
    console.log(`🚀 Lead CRM BigQuery Pipeline running on port ${PORT}`);
});