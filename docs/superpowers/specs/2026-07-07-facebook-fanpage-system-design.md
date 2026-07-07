# Facebook Fanpage Management System — Design Doc
**Date:** 2026-07-07  
**Status:** Approved by user

---

## 1. Mục tiêu

Xây dựng hệ thống quản lý 500 Facebook fanpage tự động, tăng trưởng từ 0 → 10k likes mỗi page, kiếm tiền qua affiliate/traffic. Mày chỉ monitor KPI — hệ thống tự vận hành.

---

## 2. Thông số ban đầu

- **Số page mục tiêu:** 500
- **Mục tiêu mỗi page:** 0 → 10k likes
- **Mô hình kinh doanh:** Traffic/Affiliate
- **Niche strategy:** Test nhiều niche → tìm winner → scale
- **Tăng trưởng:** Paid ads + organic + cross-promotion
- **Tự động hóa:** Cao — system tự chạy, user chỉ monitor
- **Facebook access:** Graph API + Browser automation (Playwright)
- **Content:** AI generate + curate nguồn ngoài + manual
- **Tài nguyên hiện tại:** 2 via Facebook Mỹ

---

## 3. Kiến trúc: Modular Monolith + Queue

```
┌─────────────────────────────────────────────────────┐
│                  CONTROL DASHBOARD                  │
│           (React UI — monitor KPI, alerts)          │
└───────────────────────┬─────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────┐
│                   CORE API SERVER                   │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────┐  │
│  │ Page Manager│  │Content Engine│  │  Analytics │  │
│  └─────────────┘  └──────────────┘  └────────────┘  │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────┐  │
│  │Account Pool │  │Cross-Promote │  │  Scheduler │  │
│  └─────────────┘  └──────────────┘  └────────────┘  │
│  ┌─────────────────────────────────────────────────┐ │
│  │           Facebook Interface Layer              │ │
│  │   Graph API client  │  Playwright automation   │ │
│  └─────────────────────────────────────────────────┘ │
└───────────────────────┬─────────────────────────────┘
                        │
        ┌───────────────┼───────────────┐
        ▼               ▼               ▼
   ┌─────────┐    ┌──────────┐    ┌──────────┐
   │  Redis  │    │PostgreSQL│    │Proxy Pool│
   │  Queue  │    │    DB    │    │(Resident)│
   └─────────┘    └──────────┘    └──────────┘
```

---

## 4. Các Module

### 4.1 Account Pool Manager
- Quản lý toàn bộ via Facebook accounts
- Lưu trữ cookies/session, trạng thái đăng nhập
- Gán account cho page (1 account có thể quản lý nhiều page)
- Gán proxy cố định per account (không share)
- Theo dõi health: checkpoint, ban, hạn chế tính năng
- Daily action limit configurable per account
- Auto-pause khi phát hiện vấn đề, alert user

### 4.2 Page Manager
- Database 500 pages với metadata: niche, likes, status, account owner
- Theo dõi tăng trưởng likes theo thời gian
- Gắn tag niche để compare performance
- Status tracking: active, paused, banned, sold

### 4.3 Content Engine
- **Curate:** Pull content từ RSS feeds, Reddit API, Facebook public pages theo niche
- **AI Generate:** Dùng Claude API tạo caption, post text theo niche + tone
- **Content Library:** Queue content sẵn cho mỗi page (buffer ít nhất 7 ngày)
- **Media:** Lưu ảnh/video đính kèm, resize tự động
- **Affiliate injection:** Tự động thêm affiliate link vào cuối post theo page

### 4.4 Scheduler
- BullMQ + Redis làm job queue
- Mỗi page có posting schedule riêng (số bài/ngày, khung giờ)
- Timing randomize ±30 phút để tránh pattern detection
- Priority queue: urgent jobs (manual) > scheduled > cross-promote
- Retry tự động khi fail, max 3 lần, exponential backoff

### 4.5 Cross-Promotion Engine
- Theo dõi network graph giữa các page cùng niche
- Tự động schedule share post từ page lớn sang page nhỏ hơn
- Tránh circular sharing và pattern lặp
- Rate limit: mỗi page không share quá N lần/ngày

### 4.6 Facebook Interface Layer
- Unified interface: code bên trên gọi `facebookClient.postContent(pageId, content)`
- Layer tự quyết định dùng Graph API hay Playwright
- Graph API: đăng bài, lấy metrics, manage page settings
- Playwright: like page, join groups, share post, các action cần browser
- Mỗi account = 1 isolated browser context + 1 proxy

### 4.7 Analytics & Dashboard
- Sync metrics hàng ngày từ Facebook: likes, reach, engagement, clicks
- Revenue tracking per page từ affiliate
- Niche performance comparison
- Alerts: page bị ban, account bị restrict, metrics drop >20%
- Dashboard React: bảng tổng quan, chart tăng trưởng, top pages

---

## 5. Data Model

```sql
accounts
  id, fb_account_id, cookies_json, proxy_id, status,
  last_active, daily_action_count, daily_action_limit

pages
  id, fb_page_id, account_id, niche, likes_count,
  status, affiliate_link, created_at

proxies
  id, ip, port, username, password, status, last_checked

content
  id, page_id, niche, content_type (ai/curated/manual),
  text_content, media_url, affiliate_link,
  status (queued/posted/failed), scheduled_at, posted_at

jobs
  id, type, payload_json, status, attempts, next_run_at, created_at

analytics_daily
  page_id, date, likes_count, reach, engagement_rate, clicks, revenue
```

---

## 6. Tech Stack

| Layer | Công nghệ |
|-------|-----------|
| Backend | Node.js + Express |
| Queue | Redis + BullMQ |
| Database | PostgreSQL |
| Browser automation | Playwright |
| Dashboard | React + shadcn/ui |
| AI content | Claude API (claude-sonnet-4-6) |
| Proxies | Residential proxy pool |
| Deployment | VPS Linux (Ubuntu) |

---

## 7. Safety Design

- **Account isolation:** 1 account = 1 browser context = 1 proxy. Không share.
- **Rate limiting:** Daily action limit per account, configurable
- **Human simulation:** Random delay 30s–5min giữa actions
- **Health monitoring:** Auto-detect checkpoint/ban, pause và alert
- **Gradual scale:** Không action hàng loạt — spread jobs theo thời gian

---

## 8. Phased Rollout

| Phase | Timeline | Mục tiêu |
|-------|----------|----------|
| **Phase 1** | Tuần 1-2 | Core: Account Pool + Page Manager + Scheduler + test 1 page |
| **Phase 2** | Tuần 3-4 | Content Engine (AI + curate) + Cross-promotion cơ bản |
| **Phase 3** | Tuần 5-6 | Analytics Dashboard + Alert system |
| **Phase 4** | Tháng 2+ | Scale 10 → 50 → 500 page, mua thêm via + proxy |

---

## 9. Success Criteria

- Phase 1: 1 page test đăng bài tự động được qua scheduler
- Phase 2: Content được generate và curate tự động, cross-promotion chạy
- Phase 3: Dashboard hiển thị KPI realtime, alert hoạt động
- Phase 4: 50+ page chạy song song ổn định không cần can thiệp tay
