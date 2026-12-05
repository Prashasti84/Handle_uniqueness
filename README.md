# Username and Email Uniqueness at 10 Billion Accounts

Design document | Challenge 1: "10 Billion Accounts" | Author: Prashasti | Dec 2026

Live demo: https://handle-uniqueness.onrender.com (free Render instance: the first load can take about a minute, and data resets when it restarts)

> Quickly and reliably check if a username or email is already taken during signup: fast, race-free, and accurate at massive scale.

---

## 0. TL;DR

The design rests on one simple rule: **the fast path only predicts, the database decides.**

| Concern | Decision |
|---|---|
| **Source of truth** | One DynamoDB table `handles`. One item per normalized username / email. **The primary key is the uniqueness constraint.** |
| **Race-free signup** | One `TransactWriteItems` call writes the username item, the email item and the account item, each with `attribute_not_exists(pk)`. All three succeed or none do. Exactly one concurrent signup can win a name. |
| **Fast checks** | A **Bloom filter in Redis** answers "definitely free" in ~1 to 2 ms. Taken names are served from a cache. Only cache misses read DynamoDB. |
| **Accuracy** | The check is **advisory**, the signup commit is **authoritative**. A stale cache can never create a duplicate; at worst the user sees a friendly `409` on submit. |
| **"Same name" rules** | Names are compared after **normalization**: `Alice`, `alice` and Gmail dot / `+tag` variants map to the same key. |
| **Multi-region** | All signup writes go to **one primary region** (simple and strongly consistent). Read replicas in other regions serve checks locally. |
| **Stack** | Go (API), Redis Cluster + RedisBloom, DynamoDB (+ global table read replicas, Streams), AWS Lambda (cache updater), S3 + Spark (Bloom rebuilds). |

**Targets:** check p99 < 50 ms, signup p99 < 300 ms, 1M checks/s and 20K signups/s at global peak, **zero duplicate handles**.

---

## 1. Requirements

### 1.1 Functional
1. `check(username)` / `check(email)` returns *available*, *taken* or *invalid* while the user types.
2. `signup(username, email, ...)` claims **both** the username and the email **atomically**, or neither.
3. Suggest alternatives when a username is taken (`alice` → `alice_dev`).
4. Names of deleted accounts become available again after a 30-day quarantine.

### 1.2 Non-functional
| Property | Target |
|---|---|
| Scale | 10B accounts → **20B uniqueness keys**, sized for 15B accounts |
| Check latency | p50 < 10 ms, p99 < 50 ms |
| Signup latency | p99 < 300 ms |
| Correctness | No two accounts ever share a normalized username or email |
| Availability | Checks 99.99%. Signups 99.99% (DynamoDB regional SLA); paused, never incorrect, during a full region outage |

### 1.3 Out of scope
Authentication, passwords, email verification delivery, profiles.

---

## 2. Assumptions and Capacity

| Assumption | Value | Reasoning |
|---|---|---|
| Accounts | 10B now, plan for 15B | 2 to 3 years of growth |
| Average signups | 1,000/s (~86M/day) | Large global platform |
| Peak signups | 20,000/s | 20× average (launches, viral events) |
| Checks per signup | ~50 | Typing with 300 ms debounce, retries, abandoned signups |
| **Peak checks** | **1,000,000/s** | 20,000 × 50 |
| Item size | ~150 bytes | key, accountId, status, timestamps, overhead |

| Resource | Estimate (math in [Appendix A](#appendix-a-capacity-math)) |
|---|---|
| DynamoDB storage | 20B × 150 B ≈ **3 TB** per replica |
| Bloom filters (0.1% false positives, 15B keys each) | ≈ **54 GB** per region |
| DynamoDB reads at peak | ≈ **100K/s** (only ~10% of checks reach the database) |
| DynamoDB writes at peak | 20K signups × 3 items × 2 (transactions cost 2×) ≈ **120K WCU** (above the default per-table quota, so we request an increase in advance) |
| Redis per region | ~16 primaries + 16 replicas |
| API | ~30 stateless Go pods per region at peak |

---

## 3. Architecture

```mermaid
flowchart LR
    C["Client (web / mobile)"] -->|"check, signup"| E["Edge: CDN + WAF + rate limiter"]
    E --> API["Handle Service (Go, stateless)"]

    API -->|"(1) Bloom check + cache"| R[("Redis Cluster: Bloom filters + taken-cache")]
    API -->|"(2) cache miss: read"| DR[("DynamoDB local replica")]
    API -->|"signup: TransactWriteItems"| DP[("DynamoDB primary region")]

    DP -->|"replication"| DR
    DR -->|"Streams"| L["Lambda: cache updater"]
    L -->|"BF.ADD, SET taken"| R

    DP -->|"monthly export"| S3[("S3")] --> SP["Spark Bloom builder"] -->|"swap new filter"| R
```

| Path | Share of traffic | Contract | Components |
|---|---|---|---|
| **Check** | ~98% | Fast, almost always right (may lag ~1 s) | Redis Bloom + cache, local replica |
| **Signup** | ~2% | Always right | One DynamoDB transaction in the primary region |

---

## 4. Normalization: what counts as "the same" name

Most uniqueness bugs are not races, they are **two strings humans read as the same name**. Every key is normalized before it touches a cache, filter or the database.

**Usernames**
```
n   = casefold(NFKC(trim(input)))        // "Alice.Dev" → "alice.dev"
validate  ^[a-z0-9._]{3,30}$
reject    reserved words (admin, support, root, api, www, ...)
key = "U#" + n
```
Optional hardening: fold Unicode confusables (UTS #39 skeleton) so lookalikes such as `paypa1` (digit one) collide with `paypal`. Non-ASCII lookalikes like Cyrillic `pаypal` are already rejected by the a-z rule.

**Emails**
```
domain = lowercase(punycode(domain))
local  = lowercase(local)
if domain is gmail.com / googlemail.com:  remove ".", strip "+tag", domain = gmail.com
key = "E#" + local + "@" + domain
```

The normalization code is **one shared Go library** with golden-file tests, and `norm(norm(x)) == norm(x)` is property-tested.

---

## 5. Data Model

### `handles` (DynamoDB, partition key `pk`)
| Attribute | Example | Notes |
|---|---|---|
| `pk` | `U#alice.dev` or `E#alice@gmail.com` | **Uniqueness constraint** |
| `accountId` | `acc_01JF...` | Owner |
| `st` | `ACTIVE` / `QUARANTINED` | |
| `releaseAt` | epoch seconds | Set when quarantined; also the TTL attribute |

### `accounts` (partition key `accountId`)
`username`, `email`, `displayName`, `createdAt`.

Keys are hashed by DynamoDB, so 20B items spread evenly and there are no hot partitions. No secondary indexes are needed.

---

## 6. Check Path (fast, advisory)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Handle Service
    participant R as Redis (Bloom + cache)
    participant D as DynamoDB (local replica)

    C->>A: GET /v1/usernames/Alice.Dev/availability
    A->>A: normalize + validate
    A->>R: BF.EXISTS + GET taken (one pipelined round trip)
    alt Bloom: definitely not present
        A-->>C: available (no DB call)
    else cached as taken
        A-->>C: taken + suggestions
    else Bloom says maybe, cache miss
        A->>D: GetItem (eventually consistent)
        D-->>A: item or nothing
        A->>R: SET taken (only if found)
        A-->>C: result
    end
```

**Caching rules**
| Result | Cached? | Why |
|---|---|---|
| Taken | Yes (Redis 1 h, in-pod LRU 5 min for hot names like `john`) | Stays taken for at least 30 days |
| Available | **Never** | Could be taken a millisecond later; the Bloom filter already covers free names |

---

## 7. Signup Path (authoritative, race-free)

### 7.1 One atomic transaction
```
TransactWriteItems (ClientRequestToken = signupId)    // idempotent retries for 10 min
  Put handles  {pk: U#alice.dev,       accountId}  IF attribute_not_exists(pk)
  Put handles  {pk: E#alice@gmail.com, accountId}  IF attribute_not_exists(pk)
  Put accounts {pk: accountId, ...}                IF attribute_not_exists(pk)
```
- All three items are written, or none are. No orphan usernames, no half-created accounts, no cleanup jobs.
- If the transaction is cancelled, `CancellationReasons` says which item failed, so we return `409 username_taken` or `409 email_taken`.
- `TransactionConflict` (two transactions touching the same item at the same instant) → retry once with jitter; the retry then sees the winner and returns `409`.

### 7.2 Why it is race-free
```mermaid
sequenceDiagram
    participant A as Signup A
    participant B as Signup B
    participant D as DynamoDB primary
    A->>D: Transact: put U#35;alice IF not exists ...
    B->>D: Transact: put U#35;alice IF not exists ...
    D-->>A: success
    D-->>B: cancelled (ConditionalCheckFailed on U#35;alice)
    B-->>B: 409 username_taken + suggestions
```
DynamoDB evaluates the conditions and applies the writes atomically. All writes go to **one primary region**, so there is a single place where the decision is made. Whether 2 or 2,000 users submit `alice` at once, exactly one wins.

| Scenario | Outcome |
|---|---|
| Two users submit the same username at once | One succeeds, one gets 409 |
| User double-clicks "Sign up" | Same `signupId` token → second call is a no-op returning the same result |
| Username free but email taken | Whole transaction fails, nothing written, `409 email_taken` |
| API pod crashes mid-request | Transaction is all-or-nothing; client retries with the same token |
| Check said "available", then someone else signed up | Signup returns 409 with suggestions (expected) |

### 7.3 Deleting an account
One transaction: delete the account, set both handles to `QUARANTINED` with `releaseAt = now + 30 days`. DynamoDB TTL removes them later. Because TTL deletion can lag, the signup condition becomes `attribute_not_exists(pk) OR (st = QUARANTINED AND releaseAt < :now)`, so a name is reusable exactly on time.

---

## 8. Bloom Filter

**Why:** most checks while typing are for free names (`alic`, `alice_`, `alice_d`). A Bloom filter says "definitely not taken" with **no false negatives**, using ~14 bits per key. It cuts database reads from ~1M/s to ~100K/s.

| Filter | Planned keys | False positive rate | Hashes | Memory |
|---|---|---|---|---|
| Usernames | 15B | 0.1% | 10 | ~27 GB |
| Emails | 15B | 0.1% | 10 | ~27 GB |

- **Sharding:** 1,024 sub-filters per type (`shard = hash(key) mod 1024`, ~26 MB each) spread over the Redis cluster. Each check touches one shard.
- **Updates:** after a successful signup the API does `BF.ADD` right away (best effort). DynamoDB Streams → Lambda also does `BF.ADD` in every region (guaranteed, idempotent).
- **Deletes and rebuilds:** Bloom filters can't remove keys. Released names just fall through to the database, which answers correctly. A **monthly rebuild** from the S3 export keeps the false-positive rate low, and we swap in the new filter version atomically.
- **If Redis is down:** checks skip it and read DynamoDB directly (slower, still correct).

---

## 9. Multi-Region

- **Writes (signups):** always in the **primary region**. One decision point means no cross-region races and no conflict resolution. Users far away pay ~100 to 200 ms extra on the signup click only.
- **Reads (checks):** DynamoDB global-table replicas + Redis in each region keep checks local and fast.
- **Region outage:** checks keep working everywhere. Signups pause with "please try again shortly". We **do not** automatically send signups to a replica, because replication is asynchronous and the last few writes might be missing, which could hand out a name twice. Failover to another region is a deliberate runbook step, followed by an audit of the final minutes of writes.

This is the main trade-off: **correctness over signup availability during a rare full-region outage.** If that ever becomes unacceptable, see the upgrade path in §13.

---

## 10. API

```http
GET  /v1/usernames/{name}/availability
200 { "status": "available" | "taken" | "invalid", "suggestions": ["alice_dev"] }

GET  /v1/emails/availability?email=...        (strictly rate limited, see §11)
200 { "status": "available" | "taken" | "invalid" }

POST /v1/accounts                             Idempotency-Key: <signupId>
{ "username": "Alice.Dev", "email": "alice@gmail.com" }
201 { "accountId": "acc_01JF..." }
409 { "error": "username_taken" | "email_taken", "suggestions": [...] }
```

---

## 11. Abuse and Privacy

| Threat | Mitigation |
|---|---|
| **Email enumeration** (checking if someone has an account) | Preferred: don't show email status inline. Accept the signup and email the owner "you already have an account". If inline checks are required: session token, strict rate limits, CAPTCHA after a few tries |
| Bulk username scraping | Rate limits per IP / device / session at the edge |
| Impersonation | Reserved words, optional confusable folding, 30-day quarantine on released names |

---

## 12. Failure Modes

| Failure | Behaviour |
|---|---|
| Redis shard or cluster down | Skip Redis, read DynamoDB directly; tighter rate limits protect the database |
| Stream / Lambda lag | Bloom slightly stale → a few optimistic "available" answers; the signup still rejects duplicates |
| DynamoDB throttling | Backoff with jitter, idempotent retries with the same token |
| Primary region down | Checks continue; signups paused until recovery or deliberate failover |
| Bad normalization release | Rules versioned, shadow-tested before rollout |

**Monitoring:** check latency by path (Bloom / cache / DB), measured Bloom false-positive rate, stream lag, 409 rate, transaction conflicts. A **daily auditor** on the S3 export confirms every handle points to an existing account and vice versa.

**Testing:** 1,000 concurrent signups for the same name, repeated many times → exactly one success each time. Load test at 1M checks/s with realistic hot names.

---

## 13. Alternatives Considered

| Option | Why not (for now) |
|---|---|
| **DynamoDB multi-region strong consistency (MRSC)** | Lets every region accept signups with zero data loss, but MRSC does not support transactions, so claiming username + email needs a multi-step saga with leases and a reconciler. Much more complex. **This is the upgrade path** if signups must survive a full region outage. |
| **Google Spanner / CockroachDB** | One SQL `INSERT` with two `UNIQUE` indexes, globally consistent. Also simple and reliable, but adds cost and a new platform. Good alternative. |
| **Sharded PostgreSQL** | Username and email land on different shards, so atomic signup needs 2-phase commit; resharding 20B rows is painful. |
| **Redis `SETNX` as source of truth** | Fast but not durable enough; failover can lose acknowledged writes. |
| **Bloom filter only** | False positives would wrongly reject free names. Used only as a pre-filter. |

---

## 14. Rollout

1. Normalize the existing 10B accounts offline (Spark), report collisions under the new rules, bulk-import into `handles`.
2. Build Bloom filters from the same data.
3. Run the new check service in shadow mode beside the old one, compare answers.
4. Switch signups to the new transaction path, region by region, behind a feature flag.

---

## 15. Prototype Code

A working Go implementation of this design lives in this repo. It uses **only the Go standard library** (no third-party dependencies) and runs fully in memory, or against real Redis and DynamoDB.

### Run it
```bash
go run ./cmd/server                      # everything in memory, open http://localhost:8080
go test -race ./...                      # unit + concurrency tests

# Against real backends
go run ./cmd/server -redis localhost:6379 \
  -store dynamodb -dynamo-endpoint http://localhost:8000 -create-tables
REDIS_ADDR=localhost:6379 DYNAMO_ENDPOINT=http://localhost:8000 go test ./...

# Race demo: 300 simultaneous signups for one name
go run ./cmd/server -no-rate-limit &
go run ./cmd/racedemo -n 300 -username speedy
#   201                    1
#   409 username_taken     299
```

### Where each part of the design lives
| Design section | Code |
|---|---|
| §4 Normalization (case, fullwidth, Gmail dots and `+tag`, punycode, reserved words) | `internal/normalize` |
| §5, §7 `TransactWriteItems` with `ClientRequestToken`, cancellation reasons → 409, quarantine on delete | `internal/store/dynamo.go` |
| Same semantics in memory (tests, local runs) | `internal/store/memory.go` |
| §6 Check path: in-pod cache → Bloom → taken-cache → DB; "available" never cached | `internal/handles/service.go` |
| §7.1 Retry once on `TransactionConflict`, idempotent double-clicks, suggestions on 409 | `internal/handles/service.go` |
| §8 Sharded Bloom filter (1,024 shards, k = 10 at 0.1%) | `internal/bloom` |
| §10 HTTP API, §11 per-client rate limits (strict on email checks) | `internal/api` |

### What the tests prove
| Test | Claim |
|---|---|
| `TestRaceSameUsername` | 1,000 concurrent signups for one name (mixed spellings: `alice`, `ALICE`, ...), 10 rounds → exactly 1 winner each round |
| `TestRaceCrossKeys` | 2,000 signups fighting over 30 usernames and 30 emails → no shared keys, no orphans (the §12 auditor runs after every test) |
| `TestEmailTakenWritesNothing` | Email taken → the username is not written either (all-or-nothing) |
| `TestIdempotentRetry` | Double click with the same `Idempotency-Key` returns the same account, even after the 10-minute token window |
| `TestStaleBloomStillCorrect` | A Bloom filter that missed a write gives an optimistic "available", but signup still returns 409 |
| `TestDeleteQuarantinesFor30Days` | A deleted name stays blocked for 30 days, then becomes free |
| `TestStoreContract`, `TestStoreConcurrentSignup` | The same contract passes on both the in-memory store and DynamoDB |
| `TestPlanMatchesDesignDoc`, `TestRedis` | Bloom sizing matches Appendix A (27 GB, 26 MB shards, k = 10); measured false-positive rate matches the target |

### Prototype simplifications
- **Bloom filter on Redis:** stored as plain Redis bitmaps read and written with one `BITFIELD` command per check (same math as RedisBloom, works on any Redis without modules).
- **DynamoDB Streams → Lambda** is not included; the API updates the Bloom filter and taken-cache right after each signup (the "best effort" half of §8).
- **NFKC:** only the fullwidth-character folding is implemented (what matters for ASCII-only usernames); production can use `golang.org/x/text/unicode/norm`.
- **DynamoDB client:** a small hand-written client with AWS SigV4 signing (verified against the official AWS test vector), to keep zero dependencies. Production would use `aws-sdk-go-v2`.

---

## Appendix A: Capacity Math

```
Bloom bits per key  b = -ln(p) / (ln 2)^2    hashes k = b · ln 2
p = 0.1%  →  b = 14.38 bits/key, k = 10
15B keys × 14.38 bits / 8 ≈ 27 GB per filter type → 54 GB for both
1,024 shards → ~14.6M keys, ~26 MB per shard

Storage: 20B items × 150 B ≈ 3 TB

Reads at 1M checks/s (assume 50% of checks are for taken names, 80% cache hit):
  taken: 1M × 0.5 × 0.2   = 100,000/s
  free:  1M × 0.5 × 0.001 =     500/s     → ≈ 100K reads/s

Writes at 20K signups/s: 3 items × 2 WCU (transactional) = 6 WCU each → 120K WCU
```

## Appendix B: Signup in Go (sketch)

```go
func (s *Store) CreateAccount(ctx context.Context, signupID, userKey, emailKey string, acc Account) error {
	notExists := aws.String("attribute_not_exists(pk)")
	_, err := s.ddb.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String(signupID), // makes retries idempotent
		TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String("handles"), ConditionExpression: notExists,
				Item: handleItem(userKey, acc.ID)}},
			{Put: &types.Put{TableName: aws.String("handles"), ConditionExpression: notExists,
				Item: handleItem(emailKey, acc.ID)}},
			{Put: &types.Put{TableName: aws.String("accounts"), ConditionExpression: notExists,
				Item: accountItem(acc)}},
		},
	})

	var tce *types.TransactionCanceledException
	if errors.As(err, &tce) {
		reasons := tce.CancellationReasons
		switch {
		case len(reasons) > 0 && aws.ToString(reasons[0].Code) == "ConditionalCheckFailed":
			return ErrUsernameTaken
		case len(reasons) > 1 && aws.ToString(reasons[1].Code) == "ConditionalCheckFailed":
			return ErrEmailTaken
		default:
			return ErrRetry // e.g. TransactionConflict: retry once with jitter
		}
	}
	return err
}
```

## Appendix C: References
- AWS DynamoDB Developer Guide: transactions (`TransactWriteItems`, `ClientRequestToken`), condition expressions, global tables consistency modes, TTL
- RedisBloom commands: `BF.RESERVE`, `BF.ADD`, `BF.EXISTS`, `BF.MEXISTS`
- Bloom, B. H. (1970). *Space/Time Trade-offs in Hash Coding with Allowable Errors*
- Unicode Technical Standard #39 (confusable detection)
