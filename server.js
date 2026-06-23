'use strict';

/**
 * Positive-Pathways Analytics — minimal tracking backend.
 *
 * Responsibilities:
 *   - Accept tracking events at POST /api/track
 *   - Persist each event to Supabase Postgres (falls back to a local NDJSON
 *     file when Supabase env vars are not configured)
 *   - Restrict CORS to a single allowed origin
 *   - Send a nightly (midnight) email summary of the last 24 hours
 *
 * The server is intentionally resilient: bad requests and runtime errors are
 * logged but never crash the process.
 */

require('dotenv').config();

const fs = require('fs');
const path = require('path');
const express = require('express');
const cors = require('cors');
const cron = require('node-cron');
const nodemailer = require('nodemailer');
const { createClient } = require('@supabase/supabase-js');

const PORT = process.env.PORT || 3000;
const ALLOWED_ORIGIN = process.env.ALLOWED_ORIGIN || '';
const LOG_FILE = path.join(__dirname, 'traffic_log.ndjson');

// Storage backend selection: use Supabase Postgres when configured, otherwise
// fall back to the local NDJSON file (handy for local development).
const SUPABASE_URL = process.env.SUPABASE_URL || '';
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || '';
const useSupabase = Boolean(SUPABASE_URL && SUPABASE_SERVICE_ROLE_KEY);

const supabase = useSupabase
  ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, {
      auth: { persistSession: false },
    })
  : null;

const app = express();

// ---------------------------------------------------------------------------
// Middleware
// ---------------------------------------------------------------------------

// Only allow requests from the single configured origin. Requests with no
// Origin header (e.g. server-to-server, curl) are allowed so the endpoint
// stays testable, but browsers from any other site are rejected.
const corsOptions = {
  origin(origin, callback) {
    if (!origin || origin === ALLOWED_ORIGIN) {
      return callback(null, true);
    }
    return callback(new Error(`Origin not allowed by CORS: ${origin}`));
  },
  methods: ['POST'],
};

app.use(cors(corsOptions));
app.use(express.json({ limit: '16kb' }));

// ---------------------------------------------------------------------------
// Persistence.
//
// When Supabase is configured, events are inserted as rows in the `events`
// table. Otherwise we fall back to a local NDJSON file, using a write queue
// that serializes appends so concurrent requests can't interleave and corrupt
// a line.
// ---------------------------------------------------------------------------

let writeChain = Promise.resolve();

function appendToFile(record) {
  const line = JSON.stringify(record) + '\n';
  writeChain = writeChain
    .then(
      () =>
        new Promise((resolve, reject) => {
          fs.appendFile(LOG_FILE, line, 'utf8', (err) => {
            if (err) return reject(err);
            resolve();
          });
        })
    )
    .catch((err) => {
      // Log and swallow so the chain keeps working for later writes.
      console.error('[track] Failed to append event:', err.message);
    });
  return writeChain;
}

async function insertToSupabase(record) {
  const { error } = await supabase.from('events').insert({
    event_timestamp: record.timestamp,
    page: record.page,
    referrer: record.referrer,
    event_type: record.eventType,
    received_at: record.receivedAt,
  });
  if (error) {
    throw new Error(error.message);
  }
}

function persistEvent(record) {
  if (useSupabase) {
    return insertToSupabase(record).catch((err) => {
      console.error('[track] Failed to insert event into Supabase:', err.message);
    });
  }
  return appendToFile(record);
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

app.get('/health', (req, res) => {
  res.json({ status: 'ok', time: new Date().toISOString() });
});

app.post('/api/track', (req, res) => {
  try {
    const { timestamp, page, referrer, eventType } = req.body || {};

    // referrer is allowed to be an empty string (direct visits), so we only
    // require it to be defined. The others must be non-empty strings.
    const missing = [];
    if (!timestamp) missing.push('timestamp');
    if (!page) missing.push('page');
    if (referrer === undefined || referrer === null) missing.push('referrer');
    if (!eventType) missing.push('eventType');

    if (missing.length > 0) {
      return res
        .status(400)
        .json({ error: `Missing required field(s): ${missing.join(', ')}` });
    }

    const record = {
      timestamp: String(timestamp),
      page: String(page),
      referrer: String(referrer),
      eventType: String(eventType),
      receivedAt: new Date().toISOString(),
    };

    persistEvent(record);

    // Respond immediately; the write is queued/sent and flushed in order.
    return res.status(202).json({ status: 'accepted' });
  } catch (err) {
    console.error('[track] Unexpected error handling request:', err.message);
    return res.status(500).json({ error: 'Internal server error' });
  }
});

// ---------------------------------------------------------------------------
// Nightly report (node-cron + nodemailer)
// ---------------------------------------------------------------------------

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

// Reads events from the last 24h, normalized to the shape buildSummary expects:
// { timestamp, page, referrer, eventType }.
function readEventsFromLastDay() {
  return useSupabase ? readEventsFromSupabase() : readEventsFromFile();
}

async function readEventsFromSupabase() {
  const cutoffIso = new Date(Date.now() - ONE_DAY_MS).toISOString();
  const { data, error } = await supabase
    .from('events')
    .select('event_timestamp, page, referrer, event_type')
    .gte('event_timestamp', cutoffIso);

  if (error) {
    console.error('[report] Failed to query Supabase:', error.message);
    return [];
  }

  return (data || []).map((row) => ({
    timestamp: row.event_timestamp,
    page: row.page,
    referrer: row.referrer,
    eventType: row.event_type,
  }));
}

function readEventsFromFile() {
  return new Promise((resolve) => {
    fs.readFile(LOG_FILE, 'utf8', (err, data) => {
      if (err) {
        if (err.code === 'ENOENT') {
          // No log file yet — treat as no events.
          return resolve([]);
        }
        console.error('[report] Failed to read log file:', err.message);
        return resolve([]);
      }

      const cutoff = Date.now() - ONE_DAY_MS;
      const events = [];

      for (const line of data.split('\n')) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        try {
          const event = JSON.parse(trimmed);
          const when = Date.parse(event.timestamp || event.receivedAt);
          if (!Number.isNaN(when) && when >= cutoff) {
            events.push(event);
          }
        } catch (parseErr) {
          // Skip malformed lines rather than failing the whole report.
          console.error('[report] Skipping malformed line:', parseErr.message);
        }
      }

      resolve(events);
    });
  });
}

function buildSummary(events) {
  const pageviews = events.filter((e) => e.eventType === 'pageview').length;

  const referrers = new Set();
  for (const e of events) {
    if (e.referrer && e.referrer.trim()) referrers.add(e.referrer.trim());
  }

  // Tally every event type (so signups, clicks, etc. all show up).
  const eventCounts = {};
  for (const e of events) {
    const type = e.eventType || 'unknown';
    eventCounts[type] = (eventCounts[type] || 0) + 1;
  }

  const signups = eventCounts.signup || 0;

  const lines = [
    'Positive-Pathways Analytics — Daily Traffic Report',
    `Period: last 24 hours (generated ${new Date().toISOString()})`,
    '',
    `Total pageviews:    ${pageviews}`,
    `Total events:       ${events.length}`,
    `Signups:            ${signups}`,
    `Unique referrers:   ${referrers.size}`,
    '',
    'Event breakdown:',
    ...Object.entries(eventCounts).map(([type, count]) => `  - ${type}: ${count}`),
    '',
    'Referrer list:',
    ...(referrers.size
      ? [...referrers].map((r) => `  - ${r}`)
      : ['  (none)']),
  ];

  return lines.join('\n');
}

function createTransport() {
  return nodemailer.createTransport({
    host: process.env.EMAIL_HOST,
    port: Number(process.env.EMAIL_PORT) || 465,
    secure: Number(process.env.EMAIL_PORT) === 465, // true for 465, false for others
    auth: {
      user: process.env.EMAIL_USER,
      pass: process.env.EMAIL_PASS,
    },
  });
}

async function sendDailyReport() {
  try {
    const events = await readEventsFromLastDay();
    const summary = buildSummary(events);

    if (!process.env.EMAIL_USER || !process.env.REPORT_RECEIVER) {
      console.error('[report] Email not configured; printing summary instead:\n' + summary);
      return;
    }

    const transport = createTransport();
    await transport.sendMail({
      from: `"Positive-Pathways Analytics" <${process.env.EMAIL_USER}>`,
      to: process.env.REPORT_RECEIVER,
      subject: `Daily Traffic Report — ${new Date().toISOString().slice(0, 10)}`,
      text: summary,
    });

    console.log('[report] Daily report sent to', process.env.REPORT_RECEIVER);
  } catch (err) {
    console.error('[report] Failed to send daily report:', err.message);
  }
}

// Run every night at midnight (server local time): "minute hour * * *"
cron.schedule('0 0 * * *', () => {
  console.log('[cron] Running nightly traffic report...');
  sendDailyReport();
});

// ---------------------------------------------------------------------------
// Process-level safety nets — log instead of crashing.
// ---------------------------------------------------------------------------

process.on('uncaughtException', (err) => {
  console.error('[fatal] Uncaught exception:', err.message);
});

process.on('unhandledRejection', (reason) => {
  console.error('[fatal] Unhandled rejection:', reason);
});

app.listen(PORT, () => {
  console.log(`Positive-Pathways Analytics server listening on port ${PORT}`);
  console.log(`Allowed origin: ${ALLOWED_ORIGIN || '(none configured)'}`);
  console.log(`Storage backend: ${useSupabase ? 'Supabase Postgres' : 'local NDJSON file'}`);
});
