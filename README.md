# AllIndiaDB API — v5.0.0 (Render-ready)

Tumhare `main.py` ka production-ready version. Data wahi Hugging Face S3 bucket
(`allindiadb`) se **live** padha jata hai — koi database copy nahi hoti, sab kuch
HTTP range reads + SQLite B-tree / Parquet row-group parsing se on-the-fly aata hai.

> ⚠️ **Data ka size**: `users_data.db` = 709 GB, `users1_data.db` = 807 GB,
> parquet files 15–25 GB each. Ye normal database nahi hai — har query S3 se
> pages fetch karti hai. Isliye **cold request seconds me hoti hai, warm (cached)
> milliseconds me**. Neeche "Speed" section padh lo.

---

## 1. Quick start (local)

```bash
cd allindiadb-render
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn main:app --host 0.0.0.0 --port 8000

# test
curl http://127.0.0.1:8000/health
```

Config `.env` file me already hai (bucket + keys + API key). Kuch change karna ho
to `.env` edit karo — `python-dotenv` khud load kar leta hai.

---

## 2. Render pe deploy

### Tarika A — Blueprint (recommended)

1. GitHub par naya **private** repo banao (`allindiadb-api`).
2. Zip ke **saare files** upload karo. ⚠️ `.env` **mat** daalo — Render me secrets
   Environment tab se jayenge.
3. Render → **New +** → **Blueprint** → repo select → **Apply**.
4. Deploy ke baad **Environment** tab me ye 3 secrets bharo:

   | Key | Kahan se |
   |-----|----------|
   | `AWS_ACCESS_KEY_ID` | tumhari HF access key (`.env` me hai) |
   | `AWS_SECRET_ACCESS_KEY` | tumhara HF secret (`.env` me hai) |
   | `API_KEY` | `.env` me jo generate kiya hai wahi |

5. **Manual Deploy → Deploy latest commit**. URL milega:
   `https://allindiadb-api.onrender.com`

### Tarika B — Manual Web Service

| Setting | Value |
|---|---|
| Runtime | Python 3 |
| Build Command | `pip install --upgrade pip && pip install -r requirements.txt` |
| Start Command | `uvicorn main:app --host 0.0.0.0 --port $PORT --workers 1 --timeout-keep-alive 75 --no-access-log` |
| Health Check Path | `/health` |

Non-secret env vars (ye `render.yaml` me already hain):

```
HF_S3_ENDPOINT=https://anandsinghsarkar.s3.hf.co
HF_BUCKET_NAME=allindiadb
HF_OBJECT_USERS=users_data.db
HF_OBJECT_USERS1=users1_data.db
```

### Render free tier ki sachchai

- **512 MB RAM, 0.1 CPU** — chhota hai, par chalega (workers=1, threads tuned hain).
- **15 min inactivity ke baad sleep** → next request pe ~50 s cold start.
- **750 hrs/month** free.
- Continuous 24×7 chahiye to **Starter ($7/mo)** lo — sleep nahi hoga aur CPU bhi
  zyada milega. `render.yaml` me `plan: free` ko `plan: starter` kar dena.

---

## 3. Authentication

Sab `/db/*` routes pe **`X-API-Key`** header chahiye:

```bash
curl -H "X-API-Key: <API_KEY>" \
     "https://allindiadb-api.onrender.com/db/lookup?number=9876543210"
```

- Galat/missing key → `401`
- `API_KEY` set nahi hai server pe → `503`
- `/health`, `/ping`, `/dashboard`, `/demo/lookup` public hain

---

## 4. Endpoints

| Method | Path | Kya karta hai | Speed (cold / warm) |
|--------|------|---------------|---------------------|
| GET | `/health` | liveness + bucket config | instant |
| GET | `/ping` | ultra-light ping | instant |
| GET | `/demo/lookup?number=` | **fictional** demo rows (no real data) | instant |
| GET | `/db/inspect` | table/index root pages | ~0.3 s |
| GET | `/db/status` | dono SQLite DBs ka size + columns | ~0.5 s |
| GET | `/db/info` | parsed schema info | instant |
| GET | `/db/monitor` | bucket reachability + latency | ~0.3 s |
| GET | `/db/parquet/list` | parquet datasets + row counts | ~20 s (pehli baar) |
| GET | `/db/lookup?number=` | primary mobile lookup (SQLite) | 6–7 s / **15 ms** |
| GET | `/db/lookup-alt?number=` | primary + alternate-number chain | 10 s / **6 s** |
| GET | `/db/lookup-alt-only?number=` | sirf alternate column | 11 s / **0.2 s** |
| GET | `/db/lookup-id?id=` | id column + parquet cross-check | 11–35 s |
| GET | `/db/lookup-aadhar-records?aadhar=` | strict aadhaar match | 8 s |
| GET | `/db/lookup-full?number=` | full recursive resolve (alt + id) | ~20 s |
| GET | `/db/lookup-email?email=` | email (parquet) | 5 s |
| GET | `/db/lookup-all?value=` | **saare** sources parallel | ~17 s |
| GET | `/dashboard` | HTML monitoring page | instant |

Query params ka naam dhyaan se — `number` (mobile/alt), `id`, `aadhar`, `email`,
aur `/db/lookup-all` me `value`.

### Example

```bash
KEY=c881b05a82b889bd9eeb916ca4a01ac69070e4910ef00ed6
BASE=https://allindiadb-api.onrender.com

curl -H "X-API-Key: $KEY" "$BASE/db/lookup?number=9876543210"
curl -H "X-API-Key: $KEY" "$BASE/db/lookup-email?email=devjroy@gmail.com"
curl -H "X-API-Key: $KEY" "$BASE/db/lookup-all?value=9876543210"
```

Response shape:

```json
{
  "status": "success",
  "success": true,
  "message": "Records found (primary)",
  "mode": "primary_only",
  "count": 14,
  "sources": { "users_data.db": 7, "users1_data.db": 7 },
  "errors": [],
  "stats": { },
  "latency_ms": 6813.04,
  "cached": false,
  "data": [ ]
}
```

---

## 5. Speed — kya expect karna hai

Ye engine 700 GB+ remote DB pe kaam karta hai. Speed ke 3 rules:

1. **Pehli request slow, dobara fast.** Result cache 5 min ka hai, page cache
   ~80 MB tak. Same query dobara = milliseconds.
2. **Cold request ka budget capped hai.** `SQLITE_BUDGET_SECONDS=30`,
   `PARQUET_BUDGET_SECONDS=35`, `LOOKUP_ALL_BUDGET_SECONDS=40`. Timeout ho to
   `200` + `"status": "timeout"` aata hai (hang nahi hota), aur jo mila wo `data`
   me hota hai.
3. **`/db/lookup-all` sabse bhaari hai** — 2 SQLite + 3 parquet datasets parallel.
   Agar sirf ek type ka data chahiye to specific endpoint use karo (10× fast).

Tuning knobs (`.env` / Render env):

| Var | Default | Kya karta hai |
|-----|---------|---------------|
| `S3_MAX_CONCURRENCY` | 16 | parallel S3 range reads |
| `PARALLEL_PAGE_WORKERS` | 24 | B-tree page fetch threads |
| `ALT_CHAIN_WORKERS` | 8 | alt-chain expansion pool |
| `TASK_THREADS` | 12 | per-DB / per-dataset tasks |
| `PAGE_CACHE_LIMIT` | 20000 | cached pages (~80 MB) |
| `RESPONSE_CACHE_TTL` | 300 | result cache seconds |
| `PREWARM_ON_START` | true | boot pe cache garam karo |
| `UNIVERSAL_EXPAND_SECONDS` | 12 | graph expansion ka max time |

RAM kam hai to `PARALLEL_PAGE_WORKERS` aur `TASK_THREADS` aadhe kar do.
Bada instance lo to double kar dena.

---

## 6. v4 → v5 me kya fix hua

| # | Fix |
|---|-----|
| 1 | Ek hi S3/boto3 client poore process ke liye (pehle har request naya banata tha) |
| 2 | SQLite pages batched + parallel (B-tree level-wise) |
| 3 | Saare rowids ek saath resolve (rows × depth ke bajaye ek walk) |
| 4 | Parquet row-group pruning footer statistics se |
| 5 | Parquet records **streaming batches** me (OOM nahi) |
| 6 | Result cache (5 min) + page cache (~80 MB) |
| 7 | **Deadlock fix**: alt-chain apne alag pool (`_ALT_POOL`) me chalti hai — pehle worker apne hi pool ke thread ka wait karta tha, isliye `/db/lookup-alt` aur `/db/lookup-all` hamesha hang hote the |
| 8 | Har fan-out level **remaining budget** use karta hai (pehle har level fresh timeout leta tha → 3× budget blow) |
| 9 | Primary records pehle, expansion baad me (`UNIVERSAL_EXPAND_SECONDS`) — wide graph pe bhi response khali nahi aata |
| 10 | S3 read semaphore + retry/backoff |
| 11 | Timeout ab `200 + status=timeout` deta hai, `502` nahi (client confuse nahi hota) |
| 12 | gzip + orjson + boot pe prewarm |

---

## 7. Troubleshooting

**`503 API_KEY is not configured`** — server pe `API_KEY` env set nahi hai.

**`500` / `502 Storage temporarily unavailable`** — S3 se page read fail hua.
`Retry-After: 2` aata hai, dobara try karo. Baar-baar aaye to HF keys check karo.

**`200` par `"status": "timeout"`** — query budget se zyada bhaari thi. Specific
endpoint use karo ya value narrow karo.

**Render pe pehla request 50 s le raha hai** — free tier ka sleep se uthna. Normal hai.
24×7 chahiye to Starter plan.

**`/db/parquet/list` slow** — 3 datasets ke footers padhta hai (15–25 GB files).
Pehli baar ~20 s, phir cached.

---

## 8. Files

```
main.py           # poora API (FastAPI, 2400+ lines)
requirements.txt  # pinned deps
render.yaml       # Render Blueprint
Dockerfile        # kisi bhi Docker host ke liye
Procfile          # Heroku / Railway / Render manual
runtime.txt       # Python 3.12.7
.env              # local config (secrets!) — git me mat daalo
.env.example      # template
test.sh           # smoke tests
README.md         # ye file
```

Docker se chalana:

```bash
docker build -t allindiadb-api .
docker run -p 8000:8000 --env-file .env allindiadb-api
```
