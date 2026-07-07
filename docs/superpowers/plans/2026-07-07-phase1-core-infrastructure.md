# Facebook Fanpage System — Phase 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the core infrastructure — Account Pool, Page Manager, Facebook Interface Layer, and Job Scheduler — ending with 1 test page able to auto-post content via the queue.

**Architecture:** Modular monolith with BullMQ job queue. Each module is a class with a single responsibility, communicating via direct imports. The Facebook Interface Layer routes actions to Graph API (for page token operations) or Playwright (for browser-based actions).

**Tech Stack:** Node.js 18+, Express, PostgreSQL (via `pg`), Redis + BullMQ, Playwright, Jest

## Global Constraints

- Node.js >= 18 (uses native `fetch`)
- PostgreSQL 15, Redis 7
- All DB queries use parameterized statements (no string interpolation)
- Each account gets exactly one proxy — never shared
- Human delay 30s–5min between browser actions (mocked in tests)
- Max 3 retry attempts per job, exponential backoff starting at 60s
- All modules export a singleton instance, except `FacebookClient` and `GraphAPIClient`

---

## File Structure

```
d:\Facebook - MCP\
├── src/
│   ├── db/
│   │   ├── index.js                  # DB pool, initDb(), getDb(), closeDb()
│   │   └── migrations/
│   │       └── 001_initial.sql       # All 5 tables
│   ├── modules/
│   │   ├── account-pool/
│   │   │   └── index.js              # AccountPool class (singleton)
│   │   ├── page-manager/
│   │   │   └── index.js              # PageManager class (singleton)
│   │   ├── facebook/
│   │   │   ├── graph-api.js          # GraphAPIClient(pageAccessToken)
│   │   │   ├── browser.js            # BrowserClient(cookiesJson, proxyConfig)
│   │   │   └── index.js              # FacebookClient(account, proxyConfig)
│   │   └── scheduler/
│   │       ├── index.js              # Scheduler singleton — schedulePost()
│   │       └── worker.js             # BullMQ worker — processes post_content jobs
│   └── server.js                     # Express app, REST API
├── tests/
│   ├── account-pool.test.js
│   ├── page-manager.test.js
│   ├── graph-api.test.js
│   ├── browser-client.test.js
│   ├── facebook-client.test.js
│   └── scheduler.test.js
├── package.json
├── .env.example
└── docker-compose.yml
```

---

## Task 1: Project Scaffold + Database Layer

**Files:**
- Create: `package.json`
- Create: `docker-compose.yml`
- Create: `.env.example`
- Create: `src/db/migrations/001_initial.sql`
- Create: `src/db/index.js`
- Create: `tests/db.test.js`

**Interfaces:**
- Produces: `getDb() → Pool`, `initDb() → Promise<Pool>`, `closeDb() → Promise<void>`

- [ ] **Step 1: Initialize npm project**

```bash
cd "d:\Facebook - MCP"
npm init -y
```

- [ ] **Step 2: Install dependencies**

```bash
npm install express pg bullmq playwright dotenv
npm install --save-dev jest
```

- [ ] **Step 3: Write `package.json` scripts**

Open `package.json` and replace the `"scripts"` section:

```json
{
  "name": "fb-manager",
  "version": "1.0.0",
  "scripts": {
    "start": "node src/server.js",
    "worker": "node src/modules/scheduler/worker.js",
    "test": "jest --runInBand --forceExit",
    "test:watch": "jest --watch --runInBand"
  },
  "jest": {
    "testEnvironment": "node",
    "testMatch": ["**/tests/**/*.test.js"]
  }
}
```

- [ ] **Step 4: Write `docker-compose.yml`**

```yaml
version: '3.8'
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: fbmanager
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

volumes:
  postgres_data:
```

- [ ] **Step 5: Write `.env.example`**

```
DB_HOST=localhost
DB_PORT=5432
DB_NAME=fbmanager
DB_USER=postgres
DB_PASSWORD=postgres
REDIS_HOST=localhost
REDIS_PORT=6379
PORT=3000
```

Copy to `.env`: `copy .env.example .env`

- [ ] **Step 6: Write migration SQL `src/db/migrations/001_initial.sql`**

```sql
CREATE TABLE IF NOT EXISTS proxies (
  id SERIAL PRIMARY KEY,
  ip VARCHAR(45) NOT NULL,
  port INTEGER NOT NULL,
  username VARCHAR(100),
  password VARCHAR(100),
  status VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active', 'paused', 'dead')),
  last_checked TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS accounts (
  id SERIAL PRIMARY KEY,
  fb_account_id VARCHAR(100) UNIQUE NOT NULL,
  cookies_json TEXT NOT NULL,
  proxy_id INTEGER REFERENCES proxies(id),
  status VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active', 'paused', 'banned')),
  last_active TIMESTAMPTZ,
  daily_action_count INTEGER DEFAULT 0,
  daily_action_limit INTEGER DEFAULT 50
);

CREATE TABLE IF NOT EXISTS pages (
  id SERIAL PRIMARY KEY,
  fb_page_id VARCHAR(100) UNIQUE NOT NULL,
  account_id INTEGER REFERENCES accounts(id),
  niche VARCHAR(100),
  likes_count INTEGER DEFAULT 0,
  status VARCHAR(20) DEFAULT 'active' CHECK (status IN ('active', 'paused', 'banned', 'sold')),
  affiliate_link TEXT,
  page_access_token TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS content (
  id SERIAL PRIMARY KEY,
  page_id INTEGER REFERENCES pages(id),
  niche VARCHAR(100),
  content_type VARCHAR(20) CHECK (content_type IN ('ai', 'curated', 'manual')),
  text_content TEXT,
  media_url TEXT,
  affiliate_link TEXT,
  status VARCHAR(20) DEFAULT 'queued' CHECK (status IN ('queued', 'posted', 'failed')),
  scheduled_at TIMESTAMPTZ,
  posted_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS analytics_daily (
  id SERIAL PRIMARY KEY,
  page_id INTEGER REFERENCES pages(id),
  date DATE NOT NULL,
  likes_count INTEGER DEFAULT 0,
  reach INTEGER DEFAULT 0,
  engagement_rate DECIMAL(5,2) DEFAULT 0,
  clicks INTEGER DEFAULT 0,
  revenue DECIMAL(10,2) DEFAULT 0,
  UNIQUE(page_id, date)
);
```

- [ ] **Step 7: Write `src/db/index.js`**

```javascript
require('dotenv').config();
const { Pool } = require('pg');
const fs = require('fs');
const path = require('path');

let pool;

function getDb() {
  if (!pool) throw new Error('DB not initialized. Call initDb() first.');
  return pool;
}

async function initDb() {
  pool = new Pool({
    host: process.env.DB_HOST || 'localhost',
    port: parseInt(process.env.DB_PORT || '5432'),
    database: process.env.DB_NAME || 'fbmanager',
    user: process.env.DB_USER || 'postgres',
    password: process.env.DB_PASSWORD || 'postgres',
  });
  await pool.query('SELECT 1');
  const migration = fs.readFileSync(
    path.join(__dirname, 'migrations/001_initial.sql'),
    'utf8'
  );
  await pool.query(migration);
  return pool;
}

async function closeDb() {
  if (pool) {
    await pool.end();
    pool = undefined;
  }
}

module.exports = { getDb, initDb, closeDb };
```

- [ ] **Step 8: Write failing test `tests/db.test.js`**

```javascript
const { initDb, getDb, closeDb } = require('../src/db');

describe('db', () => {
  beforeAll(() => initDb());
  afterAll(() => closeDb());

  test('getDb returns pool that can query', async () => {
    const result = await getDb().query('SELECT 1 AS val');
    expect(result.rows[0].val).toBe(1);
  });

  test('tables exist after migration', async () => {
    const result = await getDb().query(`
      SELECT table_name FROM information_schema.tables
      WHERE table_schema = 'public'
    `);
    const names = result.rows.map(r => r.table_name);
    expect(names).toContain('accounts');
    expect(names).toContain('pages');
    expect(names).toContain('proxies');
    expect(names).toContain('content');
    expect(names).toContain('analytics_daily');
  });
});
```

- [ ] **Step 9: Start Docker and run the test**

```bash
docker compose up -d
npx jest tests/db.test.js --runInBand
```

Expected output: `PASS tests/db.test.js` with 2 passing tests.

- [ ] **Step 10: Commit**

```bash
git init
git add .
git commit -m "feat: project scaffold, DB layer, initial migration"
```

---

## Task 2: Account Pool Manager

**Files:**
- Create: `src/modules/account-pool/index.js`
- Create: `tests/account-pool.test.js`

**Interfaces:**
- Consumes: `getDb()` from `../../db`
- Produces:
  - `accountPool.addAccount({ fbAccountId, cookiesJson, proxyId?, dailyActionLimit? }) → Promise<Account>`
  - `accountPool.getAvailableAccount() → Promise<Account | null>`
  - `accountPool.incrementActionCount(accountId) → Promise<void>`
  - `accountPool.pauseAccount(accountId, reason) → Promise<void>`
  - `accountPool.resetDailyCounts() → Promise<void>`
  - `Account` shape: `{ id, fb_account_id, cookies_json, proxy_id, status, daily_action_count, daily_action_limit, last_active }`

- [ ] **Step 1: Write failing tests `tests/account-pool.test.js`**

```javascript
const { getDb } = require('../src/db');

jest.mock('../src/db', () => ({
  getDb: jest.fn(),
}));

const accountPool = require('../src/modules/account-pool');

describe('AccountPool', () => {
  let mockQuery;

  beforeEach(() => {
    mockQuery = jest.fn();
    getDb.mockReturnValue({ query: mockQuery });
  });

  test('addAccount inserts and returns account row', async () => {
    const fakeAccount = { id: 1, fb_account_id: 'abc123', cookies_json: '[]', proxy_id: null, daily_action_limit: 50 };
    mockQuery.mockResolvedValue({ rows: [fakeAccount] });

    const result = await accountPool.addAccount({ fbAccountId: 'abc123', cookiesJson: '[]' });
    expect(result).toEqual(fakeAccount);
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO accounts'),
      ['abc123', '[]', null, 50]
    );
  });

  test('getAvailableAccount returns account with lowest action count', async () => {
    const fakeAccount = { id: 2, status: 'active', daily_action_count: 5, daily_action_limit: 50 };
    mockQuery.mockResolvedValue({ rows: [fakeAccount] });

    const result = await accountPool.getAvailableAccount();
    expect(result).toEqual(fakeAccount);
  });

  test('getAvailableAccount returns null when no accounts available', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    const result = await accountPool.getAvailableAccount();
    expect(result).toBeNull();
  });

  test('incrementActionCount updates count and last_active', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    await accountPool.incrementActionCount(1);
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('daily_action_count = daily_action_count + 1'),
      [1]
    );
  });

  test('pauseAccount sets status to paused', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    await accountPool.pauseAccount(1, 'checkpoint detected');
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining("status = 'paused'"),
      [1]
    );
  });

  test('resetDailyCounts sets all counts to 0', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    await accountPool.resetDailyCounts();
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('daily_action_count = 0')
    );
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

```bash
npx jest tests/account-pool.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/account-pool'`

- [ ] **Step 3: Write `src/modules/account-pool/index.js`**

```javascript
const { getDb } = require('../../db');

class AccountPool {
  async addAccount({ fbAccountId, cookiesJson, proxyId = null, dailyActionLimit = 50 }) {
    const result = await getDb().query(
      `INSERT INTO accounts (fb_account_id, cookies_json, proxy_id, daily_action_limit)
       VALUES ($1, $2, $3, $4) RETURNING *`,
      [fbAccountId, cookiesJson, proxyId, dailyActionLimit]
    );
    return result.rows[0];
  }

  async getAvailableAccount() {
    const result = await getDb().query(
      `SELECT * FROM accounts
       WHERE status = 'active' AND daily_action_count < daily_action_limit
       ORDER BY daily_action_count ASC LIMIT 1`
    );
    return result.rows[0] || null;
  }

  async incrementActionCount(accountId) {
    await getDb().query(
      `UPDATE accounts
       SET daily_action_count = daily_action_count + 1, last_active = NOW()
       WHERE id = $1`,
      [accountId]
    );
  }

  async pauseAccount(accountId, reason) {
    await getDb().query(
      `UPDATE accounts SET status = 'paused' WHERE id = $1`,
      [accountId]
    );
    console.warn(`[AccountPool] Account ${accountId} paused: ${reason}`);
  }

  async resetDailyCounts() {
    await getDb().query(`UPDATE accounts SET daily_action_count = 0`);
  }
}

module.exports = new AccountPool();
```

- [ ] **Step 4: Run test to verify it passes**

```bash
npx jest tests/account-pool.test.js
```

Expected: PASS — 6 tests passing.

- [ ] **Step 5: Commit**

```bash
git add src/modules/account-pool/index.js tests/account-pool.test.js
git commit -m "feat: account pool manager"
```

---

## Task 3: Page Manager

**Files:**
- Create: `src/modules/page-manager/index.js`
- Create: `tests/page-manager.test.js`

**Interfaces:**
- Consumes: `getDb()` from `../../db`
- Produces:
  - `pageManager.addPage({ fbPageId, accountId, niche, affiliateLink?, pageAccessToken? }) → Promise<Page>`
  - `pageManager.getPage(pageId) → Promise<Page | null>`
  - `pageManager.getActivePages() → Promise<Page[]>`
  - `pageManager.updateLikesCount(pageId, likesCount) → Promise<void>`
  - `pageManager.updateStatus(pageId, status) → Promise<void>`
  - `Page` shape: `{ id, fb_page_id, account_id, niche, likes_count, status, affiliate_link, page_access_token, created_at }`

- [ ] **Step 1: Write failing tests `tests/page-manager.test.js`**

```javascript
const { getDb } = require('../src/db');

jest.mock('../src/db', () => ({ getDb: jest.fn() }));

const pageManager = require('../src/modules/page-manager');

describe('PageManager', () => {
  let mockQuery;

  beforeEach(() => {
    mockQuery = jest.fn();
    getDb.mockReturnValue({ query: mockQuery });
  });

  test('addPage inserts and returns page row', async () => {
    const fakePage = { id: 1, fb_page_id: 'page123', account_id: 1, niche: 'fitness', likes_count: 0 };
    mockQuery.mockResolvedValue({ rows: [fakePage] });

    const result = await pageManager.addPage({ fbPageId: 'page123', accountId: 1, niche: 'fitness' });
    expect(result).toEqual(fakePage);
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO pages'),
      ['page123', 1, 'fitness', null, null]
    );
  });

  test('getPage returns page by id', async () => {
    const fakePage = { id: 1, fb_page_id: 'page123' };
    mockQuery.mockResolvedValue({ rows: [fakePage] });

    const result = await pageManager.getPage(1);
    expect(result).toEqual(fakePage);
    expect(mockQuery).toHaveBeenCalledWith(expect.stringContaining('WHERE id = $1'), [1]);
  });

  test('getPage returns null when not found', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    const result = await pageManager.getPage(999);
    expect(result).toBeNull();
  });

  test('getActivePages returns all active pages', async () => {
    const fakePages = [{ id: 1 }, { id: 2 }];
    mockQuery.mockResolvedValue({ rows: fakePages });

    const result = await pageManager.getActivePages();
    expect(result).toEqual(fakePages);
    expect(mockQuery).toHaveBeenCalledWith(expect.stringContaining("status = 'active'"));
  });

  test('updateLikesCount updates likes_count', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    await pageManager.updateLikesCount(1, 5000);
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('likes_count = $1'),
      [5000, 1]
    );
  });

  test('updateStatus updates page status', async () => {
    mockQuery.mockResolvedValue({ rows: [] });
    await pageManager.updateStatus(1, 'paused');
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('status = $1'),
      ['paused', 1]
    );
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

```bash
npx jest tests/page-manager.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/page-manager'`

- [ ] **Step 3: Write `src/modules/page-manager/index.js`**

```javascript
const { getDb } = require('../../db');

class PageManager {
  async addPage({ fbPageId, accountId, niche, affiliateLink = null, pageAccessToken = null }) {
    const result = await getDb().query(
      `INSERT INTO pages (fb_page_id, account_id, niche, affiliate_link, page_access_token)
       VALUES ($1, $2, $3, $4, $5) RETURNING *`,
      [fbPageId, accountId, niche, affiliateLink, pageAccessToken]
    );
    return result.rows[0];
  }

  async getPage(pageId) {
    const result = await getDb().query(
      `SELECT * FROM pages WHERE id = $1`,
      [pageId]
    );
    return result.rows[0] || null;
  }

  async getActivePages() {
    const result = await getDb().query(
      `SELECT * FROM pages WHERE status = 'active'`
    );
    return result.rows;
  }

  async updateLikesCount(pageId, likesCount) {
    await getDb().query(
      `UPDATE pages SET likes_count = $1 WHERE id = $2`,
      [likesCount, pageId]
    );
  }

  async updateStatus(pageId, status) {
    await getDb().query(
      `UPDATE pages SET status = $1 WHERE id = $2`,
      [status, pageId]
    );
  }
}

module.exports = new PageManager();
```

- [ ] **Step 4: Run test to verify it passes**

```bash
npx jest tests/page-manager.test.js
```

Expected: PASS — 6 tests passing.

- [ ] **Step 5: Commit**

```bash
git add src/modules/page-manager/index.js tests/page-manager.test.js
git commit -m "feat: page manager"
```

---

## Task 4: Facebook Interface — Graph API Client

**Files:**
- Create: `src/modules/facebook/graph-api.js`
- Create: `tests/graph-api.test.js`

**Interfaces:**
- Produces:
  - `new GraphAPIClient(pageAccessToken)`
  - `client.postContent(fbPageId, { textContent, mediaUrl? }) → Promise<{ success: boolean, data?, error? }>`
  - `client.getPageMetrics(fbPageId) → Promise<{ success: boolean, data?, error? }>`

- [ ] **Step 1: Write failing tests `tests/graph-api.test.js`**

```javascript
const GraphAPIClient = require('../src/modules/facebook/graph-api');

describe('GraphAPIClient', () => {
  let client;

  beforeEach(() => {
    client = new GraphAPIClient('fake-page-token');
    global.fetch = jest.fn();
  });

  afterEach(() => {
    delete global.fetch;
  });

  test('postContent sends POST to /pageId/feed and returns success', async () => {
    global.fetch.mockResolvedValue({
      json: async () => ({ id: '123_456' }),
    });

    const result = await client.postContent('page123', { textContent: 'Hello world' });
    expect(result).toEqual({ success: true, data: { id: '123_456' } });
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining('/page123/feed'),
      expect.objectContaining({ method: 'POST' })
    );
  });

  test('postContent returns error when API responds with error', async () => {
    global.fetch.mockResolvedValue({
      json: async () => ({ error: { message: 'Invalid token' } }),
    });

    const result = await client.postContent('page123', { textContent: 'Hello' });
    expect(result).toEqual({ success: false, error: 'Invalid token' });
  });

  test('getPageMetrics fetches fan_count and engagement', async () => {
    global.fetch.mockResolvedValue({
      json: async () => ({ fan_count: 1234, engagement: { count: 50 } }),
    });

    const result = await client.getPageMetrics('page123');
    expect(result.success).toBe(true);
    expect(result.data.fan_count).toBe(1234);
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining('fan_count,engagement'),
      undefined
    );
  });

  test('getPageMetrics returns error on API failure', async () => {
    global.fetch.mockResolvedValue({
      json: async () => ({ error: { message: 'Page not found' } }),
    });

    const result = await client.getPageMetrics('page123');
    expect(result).toEqual({ success: false, error: 'Page not found' });
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

```bash
npx jest tests/graph-api.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/facebook/graph-api'`

- [ ] **Step 3: Write `src/modules/facebook/graph-api.js`**

```javascript
const GRAPH_BASE = 'https://graph.facebook.com/v19.0';

class GraphAPIClient {
  constructor(pageAccessToken) {
    this.token = pageAccessToken;
  }

  async postContent(fbPageId, { textContent, mediaUrl = null }) {
    const body = { message: textContent, access_token: this.token };
    if (mediaUrl) body.link = mediaUrl;

    const res = await fetch(`${GRAPH_BASE}/${fbPageId}/feed`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (data.error) return { success: false, error: data.error.message };
    return { success: true, data };
  }

  async getPageMetrics(fbPageId) {
    const res = await fetch(
      `${GRAPH_BASE}/${fbPageId}?fields=fan_count,engagement&access_token=${this.token}`
    );
    const data = await res.json();
    if (data.error) return { success: false, error: data.error.message };
    return { success: true, data };
  }
}

module.exports = GraphAPIClient;
```

- [ ] **Step 4: Run test to verify it passes**

```bash
npx jest tests/graph-api.test.js
```

Expected: PASS — 4 tests passing.

- [ ] **Step 5: Commit**

```bash
git add src/modules/facebook/graph-api.js tests/graph-api.test.js
git commit -m "feat: graph api client"
```

---

## Task 5: Facebook Interface — Browser Client (Playwright)

**Files:**
- Create: `src/modules/facebook/browser.js`
- Create: `tests/browser-client.test.js`

**Interfaces:**
- Produces:
  - `new BrowserClient(cookiesJson, proxyConfig?)`
  - `client.init() → Promise<void>` — launches browser, loads cookies
  - `client.sharePost(postUrl) → Promise<{ success: boolean, error? }>`
  - `client.close() → Promise<void>`
  - `proxyConfig` shape: `{ ip, port, username, password }`

- [ ] **Step 1: Write failing tests `tests/browser-client.test.js`**

```javascript
jest.mock('playwright', () => ({
  chromium: {
    launch: jest.fn(),
  },
}));

const { chromium } = require('playwright');
const BrowserClient = require('../src/modules/facebook/browser');

describe('BrowserClient', () => {
  let mockPage, mockContext, mockBrowser;

  beforeEach(() => {
    mockPage = {
      goto: jest.fn().mockResolvedValue(undefined),
      click: jest.fn().mockResolvedValue(undefined),
      waitForTimeout: jest.fn().mockResolvedValue(undefined),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mockContext = {
      addCookies: jest.fn().mockResolvedValue(undefined),
      newPage: jest.fn().mockResolvedValue(mockPage),
    };
    mockBrowser = {
      newContext: jest.fn().mockResolvedValue(mockContext),
      close: jest.fn().mockResolvedValue(undefined),
    };
    chromium.launch.mockResolvedValue(mockBrowser);
  });

  test('init launches browser with proxy when proxyConfig provided', async () => {
    const proxyConfig = { ip: '1.2.3.4', port: 8080, username: 'user', password: 'pass' };
    const client = new BrowserClient('[]', proxyConfig);
    await client.init();

    expect(chromium.launch).toHaveBeenCalledWith(
      expect.objectContaining({
        proxy: expect.objectContaining({ server: 'http://1.2.3.4:8080' }),
      })
    );
    expect(mockContext.addCookies).toHaveBeenCalledWith([]);
  });

  test('init launches browser without proxy when proxyConfig is null', async () => {
    const client = new BrowserClient('[]', null);
    await client.init();

    expect(chromium.launch).toHaveBeenCalledWith(
      expect.not.objectContaining({ proxy: expect.anything() })
    );
  });

  test('sharePost opens page, clicks share buttons, returns success', async () => {
    const client = new BrowserClient('[]', null);
    await client.init();
    jest.spyOn(client, 'humanDelay').mockResolvedValue(undefined);

    const result = await client.sharePost('https://facebook.com/post/123');
    expect(result).toEqual({ success: true });
    expect(mockPage.goto).toHaveBeenCalledWith(
      'https://facebook.com/post/123',
      { waitUntil: 'domcontentloaded' }
    );
    expect(mockPage.close).toHaveBeenCalled();
  });

  test('sharePost returns error when click fails', async () => {
    mockPage.click.mockRejectedValue(new Error('Element not found'));
    const client = new BrowserClient('[]', null);
    await client.init();
    jest.spyOn(client, 'humanDelay').mockResolvedValue(undefined);

    const result = await client.sharePost('https://facebook.com/post/123');
    expect(result).toEqual({ success: false, error: 'Element not found' });
    expect(mockPage.close).toHaveBeenCalled();
  });

  test('close shuts down browser', async () => {
    const client = new BrowserClient('[]', null);
    await client.init();
    await client.close();
    expect(mockBrowser.close).toHaveBeenCalled();
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

```bash
npx jest tests/browser-client.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/facebook/browser'`

- [ ] **Step 3: Write `src/modules/facebook/browser.js`**

```javascript
const { chromium } = require('playwright');

const MIN_DELAY_MS = 30_000;
const MAX_DELAY_MS = 300_000;

class BrowserClient {
  constructor(cookiesJson, proxyConfig = null) {
    this.cookies = JSON.parse(cookiesJson);
    this.proxyConfig = proxyConfig;
    this.browser = null;
    this.context = null;
  }

  async init() {
    const launchOptions = { headless: true };
    if (this.proxyConfig) {
      launchOptions.proxy = {
        server: `http://${this.proxyConfig.ip}:${this.proxyConfig.port}`,
        username: this.proxyConfig.username,
        password: this.proxyConfig.password,
      };
    }
    this.browser = await chromium.launch(launchOptions);
    this.context = await this.browser.newContext();
    await this.context.addCookies(this.cookies);
  }

  async humanDelay() {
    const ms = MIN_DELAY_MS + Math.random() * (MAX_DELAY_MS - MIN_DELAY_MS);
    await new Promise(r => setTimeout(r, ms));
  }

  async sharePost(postUrl) {
    const page = await this.context.newPage();
    try {
      await page.goto(postUrl, { waitUntil: 'domcontentloaded' });
      await this.humanDelay();
      await page.click('[aria-label="Send this to friends or post it on your profile."]');
      await page.waitForTimeout(2000);
      await page.click('[aria-label="Share Now"]');
      return { success: true };
    } catch (err) {
      return { success: false, error: err.message };
    } finally {
      await page.close();
    }
  }

  async close() {
    if (this.browser) await this.browser.close();
  }
}

module.exports = BrowserClient;
```

- [ ] **Step 4: Run test to verify it passes**

```bash
npx jest tests/browser-client.test.js
```

Expected: PASS — 5 tests passing.

- [ ] **Step 5: Commit**

```bash
git add src/modules/facebook/browser.js tests/browser-client.test.js
git commit -m "feat: browser client (playwright)"
```

---

## Task 6: Facebook Interface — Unified Client

**Files:**
- Create: `src/modules/facebook/index.js`
- Create: `tests/facebook-client.test.js`

**Interfaces:**
- Consumes: `GraphAPIClient` from `./graph-api`, `BrowserClient` from `./browser`
- Produces:
  - `new FacebookClient(account, proxyConfig?)`
  - `client.init() → Promise<void>`
  - `client.postContent(page, { textContent, mediaUrl? }) → Promise<{ success, data?, error? }>`
  - `client.sharePost(postUrl) → Promise<{ success, error? }>`
  - `client.close() → Promise<void>`
  - `account` shape: `{ id, cookies_json, ... }`
  - `page` shape: `{ id, fb_page_id, page_access_token, ... }`

- [ ] **Step 1: Write failing tests `tests/facebook-client.test.js`**

```javascript
jest.mock('../src/modules/facebook/graph-api');
jest.mock('../src/modules/facebook/browser');

const GraphAPIClient = require('../src/modules/facebook/graph-api');
const BrowserClient = require('../src/modules/facebook/browser');
const FacebookClient = require('../src/modules/facebook');

describe('FacebookClient', () => {
  let mockGraphApi, mockBrowser;
  const account = { id: 1, cookies_json: '[]' };
  const pageWithToken = { id: 1, fb_page_id: 'page123', page_access_token: 'token-abc' };
  const pageWithoutToken = { id: 2, fb_page_id: 'page456', page_access_token: null };

  beforeEach(() => {
    mockGraphApi = { postContent: jest.fn() };
    mockBrowser = { init: jest.fn().mockResolvedValue(undefined), sharePost: jest.fn(), close: jest.fn().mockResolvedValue(undefined) };
    GraphAPIClient.mockImplementation(() => mockGraphApi);
    BrowserClient.mockImplementation(() => mockBrowser);
  });

  test('init initializes browser client', async () => {
    const client = new FacebookClient(account, null);
    await client.init();
    expect(mockBrowser.init).toHaveBeenCalled();
  });

  test('postContent uses GraphAPI when page has access token', async () => {
    mockGraphApi.postContent.mockResolvedValue({ success: true, data: { id: '123' } });
    const client = new FacebookClient(account, null);
    await client.init();

    const result = await client.postContent(pageWithToken, { textContent: 'Hello' });
    expect(result).toEqual({ success: true, data: { id: '123' } });
    expect(mockGraphApi.postContent).toHaveBeenCalledWith('page123', { textContent: 'Hello', mediaUrl: null });
  });

  test('postContent throws when page has no access token', async () => {
    const client = new FacebookClient(account, null);
    await client.init();

    await expect(
      client.postContent(pageWithoutToken, { textContent: 'Hello' })
    ).rejects.toThrow('No page access token');
  });

  test('sharePost delegates to browser client', async () => {
    mockBrowser.sharePost.mockResolvedValue({ success: true });
    const client = new FacebookClient(account, null);
    await client.init();

    const result = await client.sharePost('https://facebook.com/post/123');
    expect(result).toEqual({ success: true });
    expect(mockBrowser.sharePost).toHaveBeenCalledWith('https://facebook.com/post/123');
  });

  test('close shuts down browser', async () => {
    const client = new FacebookClient(account, null);
    await client.init();
    await client.close();
    expect(mockBrowser.close).toHaveBeenCalled();
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

```bash
npx jest tests/facebook-client.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/facebook'`

- [ ] **Step 3: Write `src/modules/facebook/index.js`**

```javascript
const GraphAPIClient = require('./graph-api');
const BrowserClient = require('./browser');

class FacebookClient {
  constructor(account, proxyConfig = null) {
    this.account = account;
    this._browser = new BrowserClient(account.cookies_json, proxyConfig);
  }

  async init() {
    await this._browser.init();
  }

  async postContent(page, { textContent, mediaUrl = null }) {
    if (!page.page_access_token) {
      throw new Error(`No page access token for page ${page.fb_page_id}`);
    }
    const api = new GraphAPIClient(page.page_access_token);
    return api.postContent(page.fb_page_id, { textContent, mediaUrl });
  }

  async sharePost(postUrl) {
    return this._browser.sharePost(postUrl);
  }

  async close() {
    await this._browser.close();
  }
}

module.exports = FacebookClient;
```

- [ ] **Step 4: Run test to verify it passes**

```bash
npx jest tests/facebook-client.test.js
```

Expected: PASS — 5 tests passing.

- [ ] **Step 5: Commit**

```bash
git add src/modules/facebook/index.js tests/facebook-client.test.js
git commit -m "feat: unified facebook client"
```

---

## Task 7: Job Queue + Scheduler + Worker

**Files:**
- Create: `src/queue/index.js`
- Create: `src/modules/scheduler/index.js`
- Create: `src/modules/scheduler/worker.js`
- Create: `tests/scheduler.test.js`

**Interfaces:**
- Consumes: `accountPool` from `../account-pool`, `pageManager` from `../page-manager`, `FacebookClient` from `../facebook`, `getDb()` from `../../db`
- Produces:
  - `scheduler.schedulePost(pageId, contentId, scheduledAt) → Promise<Job>`
  - `scheduler.schedulePostNow(pageId, contentId) → Promise<Job>`
  - Queue name: `'post_content'`
  - Job payload: `{ pageId: number, contentId: number }`

- [ ] **Step 1: Write `src/queue/index.js`**

```javascript
require('dotenv').config();

const connection = {
  host: process.env.REDIS_HOST || 'localhost',
  port: parseInt(process.env.REDIS_PORT || '6379'),
};

module.exports = { connection };
```

- [ ] **Step 2: Write failing tests `tests/scheduler.test.js`**

```javascript
jest.mock('bullmq', () => ({
  Queue: jest.fn().mockImplementation(() => ({
    add: jest.fn().mockResolvedValue({ id: 'job-1' }),
  })),
  Worker: jest.fn().mockImplementation(() => ({})),
}));

const { Queue } = require('bullmq');
const scheduler = require('../src/modules/scheduler');

describe('Scheduler', () => {
  let mockAdd;

  beforeEach(() => {
    mockAdd = jest.fn().mockResolvedValue({ id: 'job-1' });
    Queue.mockImplementation(() => ({ add: mockAdd }));
    jest.resetModules();
  });

  test('schedulePostNow adds job to post_content queue immediately', async () => {
    const { Queue: Q } = require('bullmq');
    const sched = require('../src/modules/scheduler');
    await sched.schedulePostNow(1, 42);

    expect(Q).toHaveBeenCalledWith('post_content', expect.any(Object));
  });

  test('schedulePost adds job with delay based on scheduledAt', async () => {
    const futureTime = new Date(Date.now() + 60_000).toISOString();
    const { Queue: Q } = require('bullmq');
    const sched = require('../src/modules/scheduler');

    const job = await sched.schedulePost(1, 42, futureTime);
    expect(job).toBeDefined();
  });
});
```

- [ ] **Step 3: Run test to verify it fails**

```bash
npx jest tests/scheduler.test.js
```

Expected: FAIL — `Cannot find module '../src/modules/scheduler'`

- [ ] **Step 4: Write `src/modules/scheduler/index.js`**

```javascript
const { Queue } = require('bullmq');
const { connection } = require('../../queue');

const JOB_OPTIONS = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 60_000 },
};

const JITTER_MS = 30 * 60 * 1000; // ±30 minutes

const postQueue = new Queue('post_content', { connection });

class Scheduler {
  async schedulePost(pageId, contentId, scheduledAt) {
    const baseDelay = Math.max(0, new Date(scheduledAt) - Date.now());
    const jitter = (Math.random() - 0.5) * 2 * JITTER_MS;
    const delay = Math.max(0, baseDelay + jitter);

    return postQueue.add('post_content', { pageId, contentId }, { ...JOB_OPTIONS, delay });
  }

  async schedulePostNow(pageId, contentId) {
    return postQueue.add('post_content', { pageId, contentId }, JOB_OPTIONS);
  }
}

module.exports = new Scheduler();
```

- [ ] **Step 5: Write `src/modules/scheduler/worker.js`**

```javascript
require('dotenv').config();
const { Worker } = require('bullmq');
const { connection } = require('../../queue');
const { initDb, getDb, closeDb } = require('../../db');
const accountPool = require('../account-pool');
const pageManager = require('../page-manager');
const FacebookClient = require('../facebook');

async function processPostJob(job) {
  const { pageId, contentId } = job.data;

  const page = await pageManager.getPage(pageId);
  if (!page) throw new Error(`Page ${pageId} not found`);

  const account = await accountPool.getAvailableAccount();
  if (!account) throw new Error('No available accounts — all at daily limit');

  const db = getDb();
  const { rows } = await db.query('SELECT * FROM content WHERE id = $1', [contentId]);
  const content = rows[0];
  if (!content) throw new Error(`Content ${contentId} not found`);

  const client = new FacebookClient(account);
  try {
    await client.init();
    const result = await client.postContent(page, {
      textContent: content.text_content,
      mediaUrl: content.media_url,
    });
    if (!result.success) throw new Error(result.error);

    await db.query(
      `UPDATE content SET status = 'posted', posted_at = NOW() WHERE id = $1`,
      [contentId]
    );
    await accountPool.incrementActionCount(account.id);
    console.log(`[Worker] Posted content ${contentId} to page ${pageId}`);
  } finally {
    await client.close();
  }
}

async function startWorker() {
  await initDb();
  const worker = new Worker('post_content', processPostJob, {
    connection,
    concurrency: 2,
  });

  worker.on('failed', (job, err) => {
    console.error(`[Worker] Job ${job.id} failed: ${err.message}`);
  });

  console.log('[Worker] Listening on post_content queue...');
}

startWorker().catch(err => {
  console.error('[Worker] Fatal error:', err);
  process.exit(1);
});
```

- [ ] **Step 6: Run tests to verify they pass**

```bash
npx jest tests/scheduler.test.js
```

Expected: PASS — 2 tests passing.

- [ ] **Step 7: Commit**

```bash
git add src/queue/ src/modules/scheduler/ tests/scheduler.test.js
git commit -m "feat: job queue, scheduler, and worker"
```

---

## Task 8: Express REST API + Integration Test

**Files:**
- Create: `src/server.js`
- Modify: (none — new file only)

**Interfaces:**
- Consumes: all modules above
- Produces REST endpoints:
  - `POST /proxies` — `{ ip, port, username?, password? }` → `201 { proxy }`
  - `POST /accounts` — `{ fbAccountId, cookiesJson, proxyId?, dailyActionLimit? }` → `201 { account }`
  - `GET /accounts` — `200 [Account]`
  - `POST /pages` — `{ fbPageId, accountId, niche, affiliateLink?, pageAccessToken? }` → `201 { page }`
  - `GET /pages` — `200 [Page]`
  - `POST /content` — `{ pageId, textContent, contentType?, mediaUrl?, scheduledAt? }` → `201 { content, jobId }`

- [ ] **Step 1: Write `src/server.js`**

```javascript
require('dotenv').config();
const express = require('express');
const { initDb, getDb } = require('./db');
const accountPool = require('./modules/account-pool');
const pageManager = require('./modules/page-manager');
const scheduler = require('./modules/scheduler');

const app = express();
app.use(express.json());

// Proxies
app.post('/proxies', async (req, res) => {
  const { ip, port, username = null, password = null } = req.body;
  if (!ip || !port) return res.status(400).json({ error: 'ip and port required' });
  const { rows } = await getDb().query(
    `INSERT INTO proxies (ip, port, username, password) VALUES ($1, $2, $3, $4) RETURNING *`,
    [ip, port, username, password]
  );
  res.status(201).json({ proxy: rows[0] });
});

// Accounts
app.post('/accounts', async (req, res) => {
  const { fbAccountId, cookiesJson, proxyId, dailyActionLimit } = req.body;
  if (!fbAccountId || !cookiesJson) return res.status(400).json({ error: 'fbAccountId and cookiesJson required' });
  const account = await accountPool.addAccount({ fbAccountId, cookiesJson, proxyId, dailyActionLimit });
  res.status(201).json({ account });
});

app.get('/accounts', async (req, res) => {
  const { rows } = await getDb().query(`SELECT id, fb_account_id, proxy_id, status, daily_action_count, daily_action_limit, last_active FROM accounts`);
  res.json(rows);
});

// Pages
app.post('/pages', async (req, res) => {
  const { fbPageId, accountId, niche, affiliateLink, pageAccessToken } = req.body;
  if (!fbPageId || !accountId || !niche) return res.status(400).json({ error: 'fbPageId, accountId, niche required' });
  const page = await pageManager.addPage({ fbPageId, accountId, niche, affiliateLink, pageAccessToken });
  res.status(201).json({ page });
});

app.get('/pages', async (req, res) => {
  const pages = await pageManager.getActivePages();
  res.json(pages);
});

// Content + Schedule
app.post('/content', async (req, res) => {
  const { pageId, textContent, contentType = 'manual', mediaUrl = null, scheduledAt = null } = req.body;
  if (!pageId || !textContent) return res.status(400).json({ error: 'pageId and textContent required' });

  const { rows } = await getDb().query(
    `INSERT INTO content (page_id, content_type, text_content, media_url, scheduled_at)
     VALUES ($1, $2, $3, $4, $5) RETURNING *`,
    [pageId, contentType, textContent, mediaUrl, scheduledAt]
  );
  const content = rows[0];

  let job;
  if (scheduledAt) {
    job = await scheduler.schedulePost(pageId, content.id, scheduledAt);
  } else {
    job = await scheduler.schedulePostNow(pageId, content.id);
  }

  res.status(201).json({ content, jobId: job.id });
});

// Error handler
app.use((err, req, res, next) => {
  console.error(err);
  res.status(500).json({ error: err.message });
});

async function start() {
  await initDb();
  const port = process.env.PORT || 3000;
  app.listen(port, () => console.log(`[Server] Listening on port ${port}`));
}

if (require.main === module) {
  start().catch(err => { console.error(err); process.exit(1); });
}

module.exports = app;
```

- [ ] **Step 2: Run all tests to make sure nothing is broken**

```bash
npx jest --runInBand
```

Expected: All tests PASS (db + account-pool + page-manager + graph-api + browser-client + facebook-client + scheduler).

- [ ] **Step 3: Manual smoke test — start Docker + server + verify API**

In terminal 1:
```bash
docker compose up -d
node src/server.js
```

In terminal 2 (PowerShell):
```powershell
# Add a proxy
Invoke-RestMethod -Method Post -Uri http://localhost:3000/proxies `
  -ContentType "application/json" `
  -Body '{"ip":"1.2.3.4","port":8080}'

# Add an account
Invoke-RestMethod -Method Post -Uri http://localhost:3000/accounts `
  -ContentType "application/json" `
  -Body '{"fbAccountId":"US_ACCOUNT_1","cookiesJson":"[]","dailyActionLimit":30}'

# Add a page
Invoke-RestMethod -Method Post -Uri http://localhost:3000/pages `
  -ContentType "application/json" `
  -Body '{"fbPageId":"YOUR_PAGE_ID","accountId":1,"niche":"fitness","pageAccessToken":"YOUR_PAGE_TOKEN"}'

# Queue a post
Invoke-RestMethod -Method Post -Uri http://localhost:3000/content `
  -ContentType "application/json" `
  -Body '{"pageId":1,"textContent":"Test post from FB Manager!","contentType":"manual"}'
```

Expected: Each call returns `201` with the created object. The final call returns `{ content: {...}, jobId: "..." }`.

- [ ] **Step 4: Commit**

```bash
git add src/server.js
git commit -m "feat: REST API — accounts, pages, content scheduling"
```

---

## Phase 1 Complete — Success Criteria

Run final check:

```bash
npx jest --runInBand --verbose
```

All 7 test files passing. Server starts. You can POST an account, POST a page, POST content, and a BullMQ job is created in Redis.

**Next:** Start worker separately with `node src/modules/scheduler/worker.js` — it will pick up jobs and post to Facebook via Graph API when a real `page_access_token` is provided.

**Phase 2** will add: Content Engine (AI generate + curate from RSS/Reddit), Cross-promotion scheduler.
