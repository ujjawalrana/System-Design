User: Problem Statement: Design subscription-based sports website which can display scores, game status, history for any games. Task: Lets discuss the requirements
Context:  I am a 5 Year Experience Backend Developer and want to design this system, which helps me to improve my designing skills.

<HLD Diagram>
I have created the HLD of this
graph TD
    subgraph DataSources["DATA SOURCES"]
        SR[SportRadar<br/>Cricket]
        CA[CricAPI<br/>Cricket]
        AF[API-Football<br/>Football]
    end

    SR -->|poll 5s| IW
    CA -->|poll 5s| IW
    AF -->|poll 5s| IW

    IW[INGESTION WORKER<br/>Normalize · Dedup · Validate]

    IW -->|publish| KAFKA[KAFKA<br/>scores · events · status]

    KAFKA --> DBW[DB WRITER]
    KAFKA --> CU[CACHE UPDATER]
    KAFKA --> NT[NOTIFICATION TRIGGER]

    DBW -->|persist| PG[(PostgreSQL<br/>Primary)]
    PG -->|replication| RR[(Read Replicas)]

    CU -->|update cache| REDIS[(REDIS<br/>Cache + Pub/Sub)]

    NT -->|evaluate prefs| NS[NOTIFICATION SERVICE<br/>Push · Email · SMS]
    NS -->|FCM/APNs| CLIENT_NOTIF([Clients<br/>Notifications])

    REDIS -->|pub/sub| WS[WEBSOCKET SERVERS<br/>N × 100K connections]
    WS -->|push live scores| CLIENT_LIVE([Clients<br/>Live View])

    CLIENT_LIVE -->|HTTP requests| GW[API GATEWAY<br/>Auth · Rate Limit · Tier Gate]

    GW --> US[USER SERVICE<br/>Auth · Profile · Favorites]
    GW --> MS[MATCH SERVICE<br/>Scores · History · Standings]
    GW --> SS[SUBSCRIPTION SERVICE<br/>Plans · Payments · Tier Mgmt]

    US -->|read/write| REDIS
    US -->|read/write| PG

    MS -->|cache hit| REDIS
    MS -->|cache miss| RR
    MS -->|index| ES[(Elasticsearch<br/>Search)]

    SS -->|read/write| PG
    SS -->|update tier cache| REDIS
    SS -->|create order| PAY[PAYMENT GATEWAY<br/>Razorpay / Stripe]
    PAY -->|webhook| SS

    style IW fill:#ff9800,color:#000
    style KAFKA fill:#e91e63,color:#fff
    style REDIS fill:#f44336,color:#fff
    style PG fill:#2196f3,color:#fff
    style RR fill:#2196f3,color:#fff
    style ES fill:#4caf50,color:#fff
    style WS fill:#9c27b0,color:#fff
    style GW fill:#607d8b,color:#fff
    style PAY fill:#795548,color:#fff
    style NS fill:#ff5722,color:#fff
    style CLIENT_LIVE fill:#000,color:#fff
    style CLIENT_NOTIF fill:#000,color:#fff
</HLD Diagram>

Task: Understand the HLD and the problem statement. 

GitHub Copilot: ## HLD Analysis & Requirements Discussion

Your HLD is solid and covers the core building blocks well. Let me break down the requirements and call out areas worth refining.

---

### Functional Requirements

| Area | Requirements |
|------|-------------|
| **Live Scores** | Real-time score updates (< 5s latency), ball-by-ball / play-by-play, match status (live, upcoming, completed) |
| **Game History** | Past match results, player stats, head-to-head records, standings/league tables |
| **Subscription** | Free vs Premium tiers, plan management (upgrade/downgrade/cancel), payment processing + webhook reconciliation |
| **User Management** | Auth (signup/login/OAuth), profile, favorite teams/players, notification preferences |
| **Notifications** | Score alerts, match start/end, custom triggers (e.g., "notify me when India bats") |
| **Search** | Search matches, players, teams across sports (your ES node covers this) |

---

### Non-Functional Requirements

| Concern | Target |
|---------|--------|
| **Latency** | Live scores delivered in < 2s end-to-end (API poll → client) |
| **Throughput** | Handle 100K+ concurrent WebSocket connections per node |
| **Availability** | 99.9% uptime — sports events are time-sensitive, no replays |
| **Consistency** | Eventual consistency is fine for scores; strong consistency for payments/subscriptions |
| **Scalability** | Horizontal scaling of ingestion workers, WS servers, and read replicas |

---

### Observations on Your HLD

**What's done well:**
- Kafka as the central nervous system — clean decoupling of ingestion from consumers
- Redis Pub/Sub → WebSocket fan-out — correct pattern for live push
- Read replicas for Match Service reads — good read scaling
- Separate Subscription Service with webhook-based payment — production-grade pattern

**Areas to think deeper about:**

1. **Ingestion Worker — single point of failure?** If you have one worker polling 3 APIs every 5s, a crash means no data flows. Consider running N workers with a distributed lock (Redis/Zookeeper) or partitioning by sport/source.

2. **Deduplication strategy** — How do you dedup across CricAPI and SportRadar both reporting the same cricket match? You'll need a canonical `match_id` mapping layer.

3. **WebSocket scaling** — Your diagram shows `N × 100K` connections. How do clients reconnect to the *right* server? Consider sticky sessions via consistent hashing or a connection registry in Redis.

4. **Tier gating granularity** — The API Gateway does tier gating, but what exactly is gated? Options:
   - Free: delayed scores (30s lag), limited history
   - Premium: real-time scores, full history, no ads, push notifications
   - Define this clearly — it drives caching strategy (separate cache keys per tier?)

5. **Missing: Rate limiting per tier** — Free users get 100 req/min, Premium gets 1000? This belongs in the API Gateway config but needs a backing store (Redis counters).

6. **Missing: Admin/CMS** — Who configures match schedules, sport metadata, subscription plans? An internal admin service is usually needed.

7. **Missing: Analytics pipeline** — User engagement data (what matches are popular, retention metrics) could feed from Kafka to a data warehouse.

---

### Key Design Questions to Resolve

1. **How many sports to support at launch?** (Cricket + Football, or more?) — affects schema design
2. **What happens when all upstream APIs go down?** — graceful degradation strategy
3. **Do you need multi-region?** — if users span India + UK, latency matters
4. **WebSocket vs SSE?** — SSE is simpler if you only need server→client push
5. **How do you handle mid-match subscription expiry?** — cut off immediately or let the current match finish?

---

Want to dive deeper into any specific component — like the DB schema design, Kafka topic strategy, or WebSocket scaling approach?

User: okay we can make chagges, what would you suggest ? 

GitHub Copilot: ## Suggested HLD Improvements

Based on the gaps identified, here are the changes I'd prioritize — ordered by impact:

---

### 1. Make Ingestion Workers Resilient (High Impact)

**Current:** Single ingestion worker polling all sources
**Change:** Multiple ingestion workers with partitioned ownership

```
┌─────────────────────────────────────────┐
│         INGESTION LAYER                 │
│                                         │
│  Worker-1 (Cricket) ── SportRadar       │
│  Worker-2 (Cricket) ── CricAPI          │
│  Worker-3 (Football) ── API-Football    │
│                                         │
│  Each worker:                           │
│  - Owns specific source                 │
│  - Heartbeat to Redis                   │
│  - Peer takes over on failure           │
│                                         │
│  ┌─────────────────────────┐            │
│  │ DEDUP + NORMALIZER      │            │
│  │ (canonical match_id     │            │
│  │  mapping table in PG)   │            │
│  └─────────────────────────┘            │
└─────────────────────────────────────────┘
```

**Why:** If Worker-1 dies, Worker-2 still feeds cricket data. No total blackout.

---

### 2. Add a Tier-Aware Caching Strategy (High Impact)

**Current:** Single Redis cache for Match Service
**Change:** Tier-separated cache with TTL differentiation

```
Cache Key Strategy:
─────────────────────
LIVE scores (Premium):  match:{id}:live        → TTL 5s
LIVE scores (Free):     match:{id}:live:free   → TTL 35s (30s delay)
History:                match:{id}:history     → TTL 1hr
Standings:              league:{id}:standings  → TTL 5min

Tier Gate Logic (API Gateway):
─────────────────────────────
Free  → reads from :free cache keys, 100 req/min
Premium → reads from :live cache keys, 1000 req/min
```

**Why:** This is how you monetize. Free users get delayed data, Premium gets real-time. Cache keys encode the tier difference cleanly.

---

### 3. Add Circuit Breaker on Data Sources (Medium Impact)

**Current:** Direct polling, no failure handling
**Change:** Circuit breaker per upstream API

```
                    ┌──────────────┐
  SportRadar ──────►│ Circuit      │──── OPEN (API down)
                    │ Breaker      │       └── serve stale cache
                    │              │──── CLOSED (healthy)
                    │ per source   │       └── normal polling
                    └──────────────┘
                          │
                    Fallback: serve last known
                    data from Redis + flag as
                    "delayed" to client
```

**Why:** Upstream APIs *will* go down during peak events (IPL final, World Cup). Users should still see last-known scores with a "data may be delayed" banner.

---

### 4. WebSocket Connection Registry (Medium Impact)

**Current:** N WebSocket servers, unclear routing
**Change:** Redis-backed connection registry

```
User connects → WS Server 3
Registry stores: user:123 → ws-server-3

When user reconnects (network switch):
  1. Check registry → last server = ws-server-3
  2. Try sticky reconnect
  3. If ws-server-3 is dead → assign new server, update registry

Match subscription:
  user:123 subscribes to match:456
  Redis SET: match:456:subscribers → {user:123, user:789, ...}
  
  On score update:
  PUBLISH match:456:score → all WS servers
  Each server checks local connections → pushes to subscribed users
```

**Why:** Without this, reconnected users miss updates or get duplicates.

---

### 5. Add Subscription Lifecycle Handling (Medium Impact)

**Current:** Subscription service exists but lifecycle is unclear
**Change:** Define state machine

```
Subscription States:
────────────────────
  TRIAL ──► ACTIVE ──► GRACE_PERIOD ──► EXPIRED
    │          │            │
    │          ▼            │
    │       CANCELLED       │
    │                       ▼
    └──────────────── CHURNED

Rules:
- Mid-match expiry → GRACE_PERIOD (finish current match)  
- Payment retry → 3 attempts over 7 days in GRACE_PERIOD
- Webhook from Razorpay/Stripe drives transitions
- Tier cache in Redis updated on every state change
```

**Why:** Revenue depends on getting this right. Grace periods reduce involuntary churn.

---

### 6. Add Analytics Pipeline (Low Impact, High Value Later)

**Current:** Not present
**Change:** Tap Kafka for analytics

```
KAFKA ──► existing consumers (DB Writer, Cache, Notif)
      │
      └──► ANALYTICS CONSUMER
              │
              ▼
         ┌──────────────┐
         │ ClickHouse /  │
         │ BigQuery       │  ← match popularity, user engagement
         └──────────────┘
              │
              ▼
         Dashboard (Grafana / Metabase)
```

**Why:** You'll want to know which matches drive traffic, retention by tier, and notification effectiveness. Kafka makes this nearly free to add.

---

### Summary of Changes

| # | Change | Effort | Impact |
|---|--------|--------|--------|
| 1 | Resilient ingestion workers | Medium | High |
| 2 | Tier-aware caching | Low | High |
| 3 | Circuit breaker on sources | Low | Medium |
| 4 | WS connection registry | Medium | Medium |
| 5 | Subscription state machine | Medium | Medium |
| 6 | Analytics pipeline | Low | Future |

---

I'd suggest tackling **#1 and #2 first** — they directly affect reliability and monetization. Want me to go deeper into any of these, or shall we move to **DB schema design** or **Kafka topic strategy** next?

User: do i need to make any cahnges at HDL design level ? If yes give me the updated mermaid code

GitHub Copilot: Yes, several changes are needed at the HLD level. Here's what's different and the updated Mermaid code:

### What Changed

| # | Change | Why |
|---|--------|-----|
| 1 | **Partitioned Ingestion Workers** (per source) instead of single worker | Eliminates single point of failure |
| 2 | **Circuit Breaker** between data sources and workers | Graceful degradation when APIs fail |
| 3 | **Dedup & Normalizer** as an explicit Kafka consumer | Cleaner separation — raw ingest vs canonical data |
| 4 | **Two Kafka topic groups** (raw + canonical) | Raw data → dedup → canonical topics consumed downstream |
| 5 | **WS Connection Registry** in Redis | Handles reconnects and sticky routing |
| 6 | **Analytics Consumer** from Kafka → ClickHouse | Future-proofs for engagement/business metrics |
| 7 | **Admin Service** behind API Gateway | Manage sports metadata, plans, match schedules |
| 8 | **Tier-aware cache keys** called out in Redis | Free (delayed) vs Premium (real-time) |

### Updated Mermaid Code

```mermaid
graph TD
    subgraph DataSources["DATA SOURCES"]
        SR[SportRadar<br/>Cricket]
        CA[CricAPI<br/>Cricket]
        AF[API-Football<br/>Football]
    end

    subgraph CircuitBreaker["CIRCUIT BREAKERS"]
        CB1[CB: SportRadar]
        CB2[CB: CricAPI]
        CB3[CB: API-Football]
    end

    SR -->|poll 5s| CB1
    CA -->|poll 5s| CB2
    AF -->|poll 5s| CB3

    subgraph IngestionLayer["INGESTION WORKERS (Partitioned)"]
        IW1[Worker-1<br/>SportRadar]
        IW2[Worker-2<br/>CricAPI]
        IW3[Worker-3<br/>API-Football]
    end

    CB1 -->|healthy / stale fallback| IW1
    CB2 -->|healthy / stale fallback| IW2
    CB3 -->|healthy / stale fallback| IW3

    IW1 -->|publish raw| KAFKA_RAW[KAFKA — RAW TOPICS<br/>raw.cricket · raw.football]
    IW2 -->|publish raw| KAFKA_RAW
    IW3 -->|publish raw| KAFKA_RAW

    KAFKA_RAW --> DN[DEDUP & NORMALIZER<br/>Canonical match_id mapping<br/>Cross-source dedup]

    DN -->|publish canonical| KAFKA[KAFKA — CANONICAL TOPICS<br/>scores · events · status]

    KAFKA --> DBW[DB WRITER]
    KAFKA --> CU[CACHE UPDATER]
    KAFKA --> NT[NOTIFICATION TRIGGER]
    KAFKA --> AC[ANALYTICS CONSUMER]

    DBW -->|persist| PG[(PostgreSQL<br/>Primary)]
    PG -->|replication| RR[(Read Replicas)]

    CU -->|"update cache<br/>live:{id} (TTL 5s)<br/>free:{id} (TTL 35s)"| REDIS[(REDIS<br/>Cache · Pub/Sub<br/>Tier-aware keys<br/>WS Connection Registry)]

    NT -->|evaluate prefs| NS[NOTIFICATION SERVICE<br/>Push · Email · SMS]
    NS -->|FCM / APNs| CLIENT_NOTIF([Clients<br/>Notifications])

    AC -->|stream events| CH[(ClickHouse / BigQuery<br/>Analytics Store)]
    CH --> DASH[Dashboard<br/>Grafana / Metabase]

    REDIS -->|pub/sub channels| WS[WEBSOCKET SERVERS<br/>N × 100K connections<br/>Sticky via connection registry]
    WS -->|push live scores| CLIENT_LIVE([Clients<br/>Live View])

    CLIENT_LIVE -->|HTTP requests| GW[API GATEWAY<br/>Auth · Rate Limit<br/>Tier Gate · Circuit Breaker]

    GW --> US[USER SERVICE<br/>Auth · Profile · Favorites]
    GW --> MS[MATCH SERVICE<br/>Scores · History · Standings]
    GW --> SS[SUBSCRIPTION SERVICE<br/>Plans · Payments · Tier Mgmt<br/>State Machine]
    GW --> AS[ADMIN SERVICE<br/>Sports Config · Match Schedules<br/>Plan Management]

    US -->|read/write| REDIS
    US -->|read/write| PG

    MS -->|cache hit| REDIS
    MS -->|cache miss| RR
    MS -->|index/search| ES[(Elasticsearch<br/>Search)]

    SS -->|read/write| PG
    SS -->|update tier cache| REDIS
    SS -->|create order| PAY[PAYMENT GATEWAY<br/>Razorpay / Stripe]
    PAY -->|webhook| SS

    AS -->|read/write| PG

    style IW1 fill:#ff9800,color:#000
    style IW2 fill:#ff9800,color:#000
    style IW3 fill:#ff9800,color:#000
    style DN fill:#ff9800,color:#000
    style CB1 fill:#ffc107,color:#000
    style CB2 fill:#ffc107,color:#000
    style CB3 fill:#ffc107,color:#000
    style KAFKA_RAW fill:#e91e63,color:#fff
    style KAFKA fill:#e91e63,color:#fff
    style REDIS fill:#f44336,color:#fff
    style PG fill:#2196f3,color:#fff
    style RR fill:#2196f3,color:#fff
    style ES fill:#4caf50,color:#fff
    style CH fill:#4caf50,color:#fff
    style WS fill:#9c27b0,color:#fff
    style GW fill:#607d8b,color:#fff
    style PAY fill:#795548,color:#fff
    style NS fill:#ff5722,color:#fff
    style AS fill:#607d8b,color:#fff
    style DASH fill:#009688,color:#fff
    style CLIENT_LIVE fill:#000,color:#fff
    style CLIENT_NOTIF fill:#000,color:#fff
```

### Key Architectural Differences from Your Original

```
BEFORE:  Sources → 1 Worker → 1 Kafka → Consumers
AFTER:   Sources → Circuit Breakers → N Workers → Raw Kafka → Dedup → Canonical Kafka → Consumers
```

The **two-stage Kafka** pattern (raw → canonical) is the biggest structural change. It means:
- Ingestion workers are simple — just poll and dump raw data
- Dedup/normalization is a separate, independently scalable consumer
- Downstream consumers (DB writer, cache, notifications) only see clean, deduplicated data

Want to move to **DB schema design** or **API contract design** next?

User: No, i think the design i share with you was fine, because these all things would be needed in future. this will introduced new problems like duplications. 
Final HLD:
graph TD
    subgraph DataSources["DATA SOURCES"]
        SR[SportRadar<br/>Cricket]
        CA[CricAPI<br/>Cricket]
        AF[API-Football<br/>Football]
    end

    SR -->|poll 5s| IW
    CA -->|poll 5s| IW
    AF -->|poll 5s| IW

    IW[INGESTION WORKER<br/>Normalize · Dedup · Validate]

    IW -->|publish| KAFKA[KAFKA<br/>scores · events · status]

    KAFKA --> DBW[DB WRITER]
    KAFKA --> CU[CACHE UPDATER]
    KAFKA --> NT[NOTIFICATION TRIGGER]

    DBW -->|persist| PG[(PostgreSQL<br/>Primary)]
    PG -->|replication| RR[(Read Replicas)]

    CU -->|update cache| REDIS[(REDIS<br/>Cache + Pub/Sub)]

    NT -->|evaluate prefs| NS[NOTIFICATION SERVICE<br/>Push · Email · SMS]
    NS -->|FCM/APNs| CLIENT_NOTIF([Clients<br/>Notifications])

    REDIS -->|pub/sub| WS[WEBSOCKET SERVERS<br/>N × 100K connections]
    WS -->|push live scores| CLIENT_LIVE([Clients<br/>Live View])

    CLIENT_LIVE -->|HTTP requests| GW[API GATEWAY<br/>Auth · Rate Limit · Tier Gate]

    GW --> US[USER SERVICE<br/>Auth · Profile · Favorites]
    GW --> MS[MATCH SERVICE<br/>Scores · History · Standings]
    GW --> SS[SUBSCRIPTION SERVICE<br/>Plans · Payments · Tier Mgmt]

    US -->|read/write| REDIS
    US -->|read/write| PG

    MS -->|cache hit| REDIS
    MS -->|cache miss| RR
    MS -->|index| ES[(Elasticsearch<br/>Search)]

    SS -->|read/write| PG
    SS -->|update tier cache| REDIS
    SS -->|create order| PAY[PAYMENT GATEWAY<br/>Razorpay / Stripe]
    PAY -->|webhook| SS

    style IW fill:#ff9800,color:#000
    style KAFKA fill:#e91e63,color:#fff
    style REDIS fill:#f44336,color:#fff
    style PG fill:#2196f3,color:#fff
    style RR fill:#2196f3,color:#fff
    style ES fill:#4caf50,color:#fff
    style WS fill:#9c27b0,color:#fff
    style GW fill:#607d8b,color:#fff
    style PAY fill:#795548,color:#fff
    style NS fill:#ff5722,color:#fff
    style CLIENT_LIVE fill:#000,color:#fff
    style CLIENT_NOTIF fill:#000,color:#fff

    

GitHub Copilot: 

Fair point — keeping the ingestion worker as a single unified component avoids unnecessary complexity at this stage. The dedup, normalize, and validate logic co-located in one worker is simpler and sufficient until you hit real scaling limits.

Your original HLD is clean and well-structured. Let's lock it in and move forward.

**What do you want to tackle next?**

1. **DB Schema Design** — tables for matches, scores, users, subscriptions, etc.
2. **API Contract Design** — REST endpoints, request/response shapes
3. **Kafka Topic Strategy** — topic naming, partitioning, consumer group design
4. **Deep dive into a specific service** — e.g., Subscription state machine, WebSocket fan-out, etc.

Your call.

User: lets first talk about the Models How we will design our models scalable. iam not much woried about the DB Schema.  

GitHub Copilot: ## Model Design for Multi-Sport Scalability

The core challenge: **Cricket has overs, wickets, innings. Football has goals, cards, halves. Tennis has sets, games, tiebreaks.** How do you model this without `if sport == cricket` everywhere?

---

### Strategy: Common Envelope + Sport-Specific Payload

```
┌─────────────────────────────────────────┐
│           COMMON ENVELOPE               │
│  (same structure for ALL sports)        │
│                                         │
│  matchId, sport, status, startTime,     │
│  teams[], venue, league, score summary  │
├─────────────────────────────────────────┤
│        SPORT-SPECIFIC PAYLOAD           │
│  (polymorphic — varies by sport)        │
│                                         │
│  Cricket: innings[], overs, runRate     │
│  Football: goals[], cards[], half       │
│  Tennis: sets[], currentServer          │
└─────────────────────────────────────────┘
```

---

### Core Models

#### 1. Match (Common Envelope)

```java
public class Match {
    private String matchId;           // canonical ID
    private Sport sport;              // CRICKET, FOOTBALL, TENNIS
    private MatchStatus status;       // SCHEDULED, LIVE, COMPLETED, ABANDONED
    private Long startTime;
    private Long endTime;
    private Venue venue;
    private League league;
    private List<Team> teams;         // always 2 (or more for future sports)
    private ScoreSummary scoreSummary; // quick glance scores
    private SportDetail sportDetail;  // <-- POLYMORPHIC
    private Map<String, Object> meta; // extensible metadata
}
```

#### 2. ScoreSummary (Universal — works on listing pages)

```java
public class ScoreSummary {
    private String displayScore;      // "IND 250/4 (42.3) vs AUS 189"
    private List<TeamScore> teamScores;
    private String statusText;        // "India needs 62 runs in 46 balls"
}

public class TeamScore {
    private String teamId;
    private String teamName;
    private String score;             // "250/4" or "3" — sport-agnostic string
    private boolean isbatting;        // applicable for cricket
}
```

**Why `String score` instead of `int runs, int wickets`?** Because this model powers the **listing API**. Every sport renders differently. The ingestion worker formats this string. Clients just display it.

#### 3. SportDetail (Polymorphic — the key design)

```java
// Marker interface — deserialized based on `sport` field
public interface SportDetail {
    Sport getSport();
}
```

```java
public class CricketDetail implements SportDetail {
    private List<Innings> innings;
    private String currentInnings;     // "2nd"
    private float currentRunRate;
    private float requiredRunRate;
    private String equation;           // "Need 62 off 46"
    private Toss toss;
    private BowlerStats currentBowler;
    private BatsmanStats currentBatsman;
    private List<BallEvent> recentBalls; // last 6-12 balls
}

public class Innings {
    private String inningsId;
    private String battingTeamId;
    private int runs;
    private int wickets;
    private float overs;
    private List<BatsmanStats> batsmen;
    private List<BowlerStats> bowlers;
    private List<Over> overDetails;     // ball-by-ball
}
```

```java
public class FootballDetail implements SportDetail {
    private int currentMinute;
    private String half;               // "1H", "2H", "ET", "PEN"
    private int addedTime;
    private List<GoalEvent> goals;
    private List<CardEvent> cards;
    private List<SubstitutionEvent> substitutions;
    private Possession possession;      // home: 55%, away: 45%
}
```

```java
public class TennisDetail implements SportDetail {
    private List<SetScore> sets;
    private String currentSet;
    private GameScore currentGame;      // "40-30"
    private String servingPlayerId;
    private int aces;
    private int doubleFaults;
}
```

**Adding a new sport = implement `SportDetail` + write an ingestion adapter. Zero changes to existing models.**

---

### 4. Event Model (For Kafka + Live Updates)

```java
public class MatchEvent {
    private String eventId;            // UUID
    private String matchId;
    private Sport sport;
    private EventType eventType;       // SCORE_UPDATE, STATUS_CHANGE, WICKET, GOAL, etc.
    private long timestamp;
    private SportEvent sportEvent;     // <-- polymorphic again
}

public interface SportEvent {}

// Cricket events
public class BallEvent implements SportEvent {
    private float over;                // 42.3
    private int runs;
    private boolean isWicket;
    private boolean isBoundary;
    private boolean isSix;
    private String batsmanId;
    private String bowlerId;
    private WicketDetail wicketDetail; // nullable
    private String commentary;
}

// Football events
public class GoalEvent implements SportEvent {
    private int minute;
    private String scorerId;
    private String assistById;
    private boolean isOwnGoal;
    private boolean isPenalty;
}

public class CardEvent implements SportEvent {
    private int minute;
    private String playerId;
    private CardType cardType;         // YELLOW, RED
}
```

---

### 5. User & Subscription Models

```java
public class User {
    private String userId;
    private String email;
    private String phone;
    private AuthProvider authProvider;  // GOOGLE, PHONE_OTP, EMAIL
    private Tier tier;                 // FREE, PREMIUM, PREMIUM_PLUS
    private List<String> favoriteTeams;
    private List<String> favoritePlayers;
    private NotificationPrefs notificationPrefs;
    private long createdAt;
}

public class Subscription {
    private String subscriptionId;
    private String userId;
    private String planId;
    private SubscriptionStatus status; // TRIAL, ACTIVE, GRACE_PERIOD, EXPIRED, CANCELLED
    private long startDate;
    private long endDate;
    private long nextBillingDate;
    private String paymentMethodId;
    private List<PaymentRecord> paymentHistory;
}

public enum SubscriptionStatus {
    TRIAL,          // 7-day free trial
    ACTIVE,         // paid and current
    GRACE_PERIOD,   // payment failed, retrying (7 days)
    EXPIRED,        // grace period ended
    CANCELLED       // user cancelled
}
```

---

### 6. Deserialization Strategy (How Polymorphism Works at Runtime)

```java
// Jackson annotation on Match
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "sport")
@JsonSubTypes({
    @Type(value = CricketDetail.class, name = "CRICKET"),
    @Type(value = FootballDetail.class, name = "FOOTBALL"),
    @Type(value = TennisDetail.class, name = "TENNIS")
})
public interface SportDetail { ... }
```

When you add a new sport:
1. Create `KabaddiDetail implements SportDetail`
2. Add `@Type(value = KabaddiDetail.class, name = "KABADDI")`
3. Write `KabaddiIngestionAdapter`
4. **Done.** No changes to Match, Kafka, caching, or API layer.

---

### Model Relationships Overview

```
Match ──────── 1:1 ──── ScoreSummary (listing view)
  │
  └──── 1:1 ──── SportDetail (polymorphic detail view)
                    ├── CricketDetail ── Innings[] ── Over[] ── BallEvent[]
                    ├── FootballDetail ── GoalEvent[], CardEvent[]
                    └── TennisDetail ── SetScore[], GameScore

MatchEvent ── 1:1 ── SportEvent (polymorphic)
                    ├── BallEvent
                    ├── GoalEvent
                    ├── CardEvent
                    └── ...

User ── 1:N ── Subscription
User ── M:N ── Team (favorites)
```

---

### Why This Design Scales

| Concern | How it's handled |
|---------|-----------------|
| **New sport** | New `SportDetail` impl + ingestion adapter. Zero existing code changes |
| **API response size** | `ScoreSummary` for lists, full `SportDetail` only on detail page |
| **Kafka serialization** | `sport` field drives deserialization — one topic handles all sports |
| **Cache key design** | `match:{sport}:{id}` — sport is part of the key |
| **Live updates** | `MatchEvent` with polymorphic `SportEvent` — WebSocket pushes only the delta |

Want to go deeper into any specific model, or move to **API contracts** next?

User: if user want Notification from 3 different match, how that is possible using the current models.

GitHub Copilot: Good catch — the current models have a gap here. `NotificationPrefs` on `User` is global ("send me push notifications"), but there's no model for **"notify me for THIS specific match."**

### What's Missing

```
Current:   User ── NotificationPrefs (global: push=ON, email=OFF)
                   ❌ No per-match subscription

Needed:    User ── NotificationPrefs (global channel prefs)
              │
              └── MatchNotification[] (per-match alert rules)
```

### Models to Add

#### 1. MatchNotification (User ↔ Match link)

```java
public class MatchNotification {
    private String id;
    private String userId;
    private String matchId;
    private Sport sport;
    private Set<AlertType> alerts;     // what events to notify
    private long createdAt;
    private boolean active;            // user can mute without deleting
}
```

#### 2. AlertType (What triggers a notification)

```java
public enum AlertType {
    // Common
    MATCH_START,
    MATCH_END,
    SCORE_UPDATE,          // every score change (high volume)

    // Cricket-specific
    WICKET,
    BOUNDARY,
    OVER_COMPLETE,
    INNINGS_BREAK,
    MILESTONE,             // century, 5-wicket haul

    // Football-specific
    GOAL,
    RED_CARD,
    HALF_TIME,
    PENALTY,

    // Tennis-specific
    SET_WON,
    MATCH_POINT
}
```

#### 3. Updated NotificationPrefs (Global channel config)

```java
public class NotificationPrefs {
    private boolean pushEnabled;
    private boolean emailEnabled;
    private boolean smsEnabled;
    private boolean quietHoursEnabled;
    private int quietStart;            // 2300 (11 PM)
    private int quietEnd;              // 0700 (7 AM)
}
```

### How It Works for 3 Matches

```
User: "ujjawal" (tier: PREMIUM)
├── NotificationPrefs: { push: ON, email: OFF, sms: OFF }
│
├── MatchNotification {
│     matchId: "IND-vs-AUS-2026-04-05"
│     sport: CRICKET
│     alerts: [WICKET, BOUNDARY, INNINGS_BREAK, MATCH_END]
│   }
├── MatchNotification {
│     matchId: "MAN-UTD-vs-LIV-2026-04-05"
│     sport: FOOTBALL
│     alerts: [GOAL, RED_CARD, MATCH_END]
│   }
└── MatchNotification {
      matchId: "FED-vs-NAD-2026-04-05"
      sport: TENNIS
      alerts: [SET_WON, MATCH_POINT]
    }
```

### Flow: How Notification Trigger Uses This

```
1. Kafka event arrives:
   MatchEvent { matchId: "IND-vs-AUS-...", eventType: WICKET }

2. NOTIFICATION TRIGGER consumer:
   a. Lookup: Redis SET → match:IND-vs-AUS:subscribers → [user:ujjawal, user:xyz, ...]
   b. For each user, check: does their MatchNotification include WICKET? → YES
   c. Check global prefs: pushEnabled=true, not in quiet hours
   d. Send push notification via FCM

3. Fan-out is per-match, not broadcast to all users.
```

### Redis Structure for Fast Lookup

```
# Who is subscribed to this match?
SET  match:{matchId}:subscribers  →  {userId1, userId2, userId3}

# What does this user want for this match?
HASH  user:{userId}:match_alerts:{matchId}  →  {WICKET:1, GOAL:1, MATCH_END:1}

# Quick check: is this user subscribed to anything?
SET  user:{userId}:watched_matches  →  {matchId1, matchId2, matchId3}
```

### Updated Model Relationships

```
User ── 1:1 ── NotificationPrefs (global: channels, quiet hours)
  │
  └── 1:N ── MatchNotification (per match)
                ├── matchId
                ├── sport
                └── alerts: Set<AlertType>

MatchEvent (from Kafka)
  │
  └── NOTIFICATION TRIGGER
        ├── Redis: match:{id}:subscribers → [user1, user2]
        ├── Redis: user:{id}:match_alerts:{matchId} → {WICKET, GOAL}
        ├── Check global prefs (push ON? quiet hours?)
        └── Dispatch to NOTIFICATION SERVICE
```

### Edge Cases to Handle

| Case | Behavior |
|------|----------|
| Match ends | Auto-set `active=false` on all `MatchNotification` for that match |
| User on Free tier subscribes to 5 matches | Tier gate: Free = max 2, Premium = unlimited |
| Cricket SCORE_UPDATE alert | High volume (every ball) — rate limit to 1 push per over instead |
| User uninstalls app | FCM returns `NotRegistered` → mark pushEnabled=false |

Want to continue refining models, or move to **API contracts / Kafka topic design**?

User: i want if a new game is comming a user should be able to subscribe that also. so that user got notified. for any new match of that game.

GitHub Copilot: 

### Game-Level Subscription

So the user wants to say **"I follow Cricket — notify me whenever ANY new cricket match starts"**, not just subscribe to individual matches.

### What's Needed

```
Current:   User ── MatchNotification (per specific match)
                   ❌ No game/sport-level subscription

Needed:    User ── GameSubscription (sport/league level)
              │
              └── MatchNotification (per specific match — auto-created or manual)
```

### New Model: GameSubscription

```java
public class GameSubscription {
    private String id;
    private String userId;
    private Sport sport;               // CRICKET, FOOTBALL, TENNIS, KABADDI
    private String leagueId;           // nullable — null means ALL leagues of this sport
    private String teamId;             // nullable — null means ALL teams
    private Set<AlertType> defaultAlerts;  // alerts auto-applied to new matches
    private boolean active;
    private long createdAt;
}
```

### Subscription Granularity

```
Level 1 — Sport:         "Notify me for ALL Cricket matches"
Level 2 — Sport+League:  "Notify me for ALL IPL matches"  
Level 3 — Sport+Team:    "Notify me for ALL India matches"
Level 4 — Specific Match: "Notify me for IND vs AUS Apr 5" (existing MatchNotification)
```

### Examples

```
User: "ujjawal"
│
├── GameSubscription {
│     sport: CRICKET
│     leagueId: null          // ALL cricket
│     teamId: null
│     defaultAlerts: [MATCH_START, MATCH_END, WICKET]
│   }
│
├── GameSubscription {
│     sport: FOOTBALL
│     leagueId: "EPL"         // only English Premier League
│     teamId: null
│     defaultAlerts: [MATCH_START, GOAL, MATCH_END]
│   }
│
├── GameSubscription {
│     sport: CRICKET
│     leagueId: null
│     teamId: "IND"           // only India matches
│     defaultAlerts: [MATCH_START, WICKET, BOUNDARY, MATCH_END]
│   }
│
└── MatchNotification {        // existing — manual subscribe
      matchId: "FED-vs-NAD-2026-04-05"
      alerts: [SET_WON, MATCH_POINT]
    }
```

### Flow: New Match Created → Auto-Notify Subscribers

```
1. New match scheduled:
   Match { matchId: "CSK-vs-MI-2026-04-10", sport: CRICKET, league: "IPL", teams: [CSK, MI] }

2. MATCH SERVICE publishes to Kafka:
   Topic: match.lifecycle
   Event: { type: MATCH_SCHEDULED, matchId, sport, leagueId, teamIds }

3. NOTIFICATION TRIGGER consumer:
   a. Query: Find all GameSubscriptions where:
      - sport = CRICKET AND leagueId IS NULL (all cricket subscribers)
      - sport = CRICKET AND leagueId = "IPL" (IPL subscribers)
      - sport = CRICKET AND teamId IN ("CSK", "MI") (team followers)

   b. For each matched user:
      - Auto-create a MatchNotification with their defaultAlerts
      - Send "New match: CSK vs MI on Apr 10" push notification

   c. Dedup: if user matches multiple rules (follows cricket + follows CSK),
      create only ONE MatchNotification, merge alerts from all matching rules.
```

### Redis Structure

```
# Sport-level subscribers (fast fan-out)
SET  game:CRICKET:subscribers          → {userId1, userId2, ...}
SET  game:CRICKET:league:IPL:subscribers → {userId3, userId4, ...}
SET  game:CRICKET:team:IND:subscribers   → {userId1, userId5, ...}

# User's game subscriptions (for profile page)
SET  user:{userId}:game_subscriptions  → {subId1, subId2, ...}
HASH user:{userId}:game_sub:{subId}    → {sport, leagueId, teamId, alerts}
```

### Alert Resolution Priority

When a user has overlapping subscriptions, merge with **most specific wins**:

```
User has:
  1. GameSubscription: CRICKET, all, alerts=[MATCH_START, MATCH_END]
  2. GameSubscription: CRICKET, team=IND, alerts=[MATCH_START, WICKET, BOUNDARY, MATCH_END]

Match: IND vs AUS (Cricket)
→ Both rules match
→ Merge alerts: {MATCH_START, MATCH_END, WICKET, BOUNDARY}
→ Create ONE MatchNotification with merged set
```

### Updated Model Relationships

```
User ── 1:1 ── NotificationPrefs (global: channels, quiet hours)
  │
  ├── 1:N ── GameSubscription (sport/league/team level)
  │             ├── sport
  │             ├── leagueId (nullable)
  │             ├── teamId (nullable)
  │             └── defaultAlerts: Set<AlertType>
  │                    │
  │                    └── auto-creates ──→ MatchNotification (on new match)
  │
  └── 1:N ── MatchNotification (per specific match)
                ├── matchId
                ├── source: MANUAL | AUTO_GAME_SUB
                └── alerts: Set<AlertType>
```

### Tier Gating

| Tier | Game Subscriptions | Match Notifications |
|------|--------------------|---------------------|
| Free | 1 sport, no league/team filter | Max 2 active matches |
| Premium | 3 sports, league + team filter | Unlimited |
| Premium+ | Unlimited, all filters | Unlimited |

### MatchNotification Updated

```java
public class MatchNotification {
    private String id;
    private String userId;
    private String matchId;
    private Sport sport;
    private Set<AlertType> alerts;
    private SubscriptionSource source;  // NEW — how was this created?
    private String gameSubscriptionId;  // NEW — nullable, links back to GameSubscription
    private long createdAt;
    private boolean active;
}

public enum SubscriptionSource {
    MANUAL,           // user explicitly subscribed to this match
    AUTO_GAME_SUB     // auto-created from GameSubscription
}
```

**Why track `source`?** If a user unsubscribes from a `GameSubscription`, you can bulk-delete all `AUTO_GAME_SUB` MatchNotifications linked to it — without touching their manual ones.

---

Want to move to **API contracts** or **Kafka topic design** next?

User: okay as you have the complete understanding of my req. lets share the final models structure. and as we have made few cahnges in the notification. try to model in a scalable. way and also write down the bottleneck as well. 

GitHub Copilot: ## Final Models Structure

---

### 1. Sport & Venue (Reference Data)

```java
public enum Sport {
    CRICKET, FOOTBALL, TENNIS, KABADDI, BASKETBALL
}

public class League {
    private String leagueId;
    private Sport sport;
    private String name;              // "IPL", "EPL", "Roland Garros"
    private String country;
    private String season;            // "2026"
    private boolean active;
}

public class Team {
    private String teamId;
    private Sport sport;
    private String name;
    private String shortName;         // "IND", "MUN"
    private String logoUrl;
    private String leagueId;
}

public class Player {
    private String playerId;
    private String name;
    private String teamId;
    private Sport sport;
    private String role;              // "Batsman", "Forward", etc.
    private String imageUrl;
}

public class Venue {
    private String venueId;
    private String name;
    private String city;
    private String country;
    private int capacity;
}
```

---

### 2. Match (Common Envelope + Polymorphic Detail)

```java
public class Match {
    private String matchId;
    private Sport sport;
    private MatchStatus status;
    private String leagueId;
    private List<MatchTeam> teams;
    private Venue venue;
    private long startTime;
    private long endTime;
    private ScoreSummary scoreSummary;
    private SportDetail sportDetail;   // polymorphic
    private String sourceMatchId;      // upstream API's ID (for dedup)
    private long lastUpdatedAt;
    private Map<String, Object> meta;
}

public enum MatchStatus {
    SCHEDULED, LIVE, INNINGS_BREAK, HALF_TIME,
    COMPLETED, ABANDONED, POSTPONED
}

public class MatchTeam {
    private String teamId;
    private String teamName;
    private String shortName;
    private boolean isHome;           // relevant for football
}
```

---

### 3. ScoreSummary (Powers listing pages — all sports)

```java
public class ScoreSummary {
    private List<TeamScore> teamScores;
    private String statusText;         // "India needs 62 off 46 balls"
    private String displayScore;       // "IND 250/4 vs AUS 189/10"
}

public class TeamScore {
    private String teamId;
    private String score;              // "250/4" | "3" | "6-4, 3-6, 7-5"
    private boolean isActive;          // currently batting/playing
}
```

---

### 4. SportDetail (Polymorphic)

```java
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "sport")
@JsonSubTypes({
    @Type(value = CricketDetail.class, name = "CRICKET"),
    @Type(value = FootballDetail.class, name = "FOOTBALL"),
    @Type(value = TennisDetail.class, name = "TENNIS")
})
public interface SportDetail {
    Sport getSport();
}
```

#### Cricket

```java
public class CricketDetail implements SportDetail {
    private List<Innings> innings;
    private String currentInnings;
    private float currentRunRate;
    private float requiredRunRate;
    private String equation;
    private Toss toss;
    private BatsmanStats onStrikeBatsman;
    private BatsmanStats offStrikeBatsman;
    private BowlerStats currentBowler;
    private List<String> recentBalls;  // ["1","4","W","0","6","2"]
}

public class Innings {
    private String inningsId;
    private String battingTeamId;
    private int runs;
    private int wickets;
    private float overs;
    private int extras;
    private List<BatsmanStats> batsmen;
    private List<BowlerStats> bowlers;
    private List<Over> overDetails;
}

public class BatsmanStats {
    private String playerId;
    private String name;
    private int runs;
    private int balls;
    private int fours;
    private int sixes;
    private float strikeRate;
    private boolean isOut;
    private String dismissal;
}

public class BowlerStats {
    private String playerId;
    private String name;
    private float overs;
    private int maidens;
    private int runsConceded;
    private int wickets;
    private float economy;
}

public class Over {
    private int overNumber;
    private String bowlerId;
    private List<BallEvent> balls;
}

public class Toss {
    private String wonByTeamId;
    private String decision;           // "BAT" | "BOWL"
}
```

#### Football

```java
public class FootballDetail implements SportDetail {
    private int currentMinute;
    private String period;             // "1H", "2H", "HT", "ET1", "ET2", "PEN"
    private int addedTime;
    private Possession possession;
    private List<GoalEvent> goals;
    private List<CardEvent> cards;
    private List<SubstitutionEvent> substitutions;
}

public class Possession {
    private int homePercent;
    private int awayPercent;
}

public class SubstitutionEvent {
    private int minute;
    private String playerInId;
    private String playerOutId;
    private String teamId;
}
```

#### Tennis

```java
public class TennisDetail implements SportDetail {
    private List<SetScore> sets;
    private int currentSetNumber;
    private GameScore currentGame;
    private String servingPlayerId;
    private int totalAces;
    private int totalDoubleFaults;
}

public class SetScore {
    private int setNumber;
    private int homeGames;
    private int awayGames;
    private TieBreakScore tieBreak;    // nullable
}

public class GameScore {
    private String homePoints;         // "40", "AD"
    private String awayPoints;         // "30", "40"
}
```

---

### 5. Event Models (Kafka + WebSocket)

```java
public class MatchEvent {
    private String eventId;
    private String matchId;
    private Sport sport;
    private EventType eventType;
    private long timestamp;
    private SportEvent sportEvent;     // polymorphic
}

public enum EventType {
    // Common
    MATCH_SCHEDULED, MATCH_START, MATCH_END, SCORE_UPDATE, STATUS_CHANGE,

    // Cricket
    BALL, WICKET, BOUNDARY, SIX, OVER_COMPLETE, INNINGS_BREAK, MILESTONE,

    // Football
    GOAL, CARD, SUBSTITUTION, HALF_TIME, PENALTY_AWARDED,

    // Tennis
    POINT, GAME_WON, SET_WON, MATCH_POINT
}

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "sport")
@JsonSubTypes({
    @Type(value = BallEvent.class, name = "CRICKET"),
    @Type(value = GoalEvent.class, name = "FOOTBALL_GOAL"),
    @Type(value = CardEvent.class, name = "FOOTBALL_CARD"),
    @Type(value = TennisPointEvent.class, name = "TENNIS")
})
public interface SportEvent {}

public class BallEvent implements SportEvent {
    private float over;
    private int runs;
    private boolean isWicket;
    private boolean isBoundary;
    private boolean isSix;
    private boolean isNoBall;
    private boolean isWide;
    private String batsmanId;
    private String bowlerId;
    private WicketDetail wicketDetail;
    private String commentary;
}

public class WicketDetail {
    private String batsmanId;
    private String dismissalType;      // "BOWLED", "CAUGHT", "LBW", "RUN_OUT"
    private String fielderId;
}

public class GoalEvent implements SportEvent {
    private int minute;
    private String scorerId;
    private String assistById;
    private String teamId;
    private boolean isOwnGoal;
    private boolean isPenalty;
}

public class CardEvent implements SportEvent {
    private int minute;
    private String playerId;
    private String teamId;
    private CardType cardType;         // YELLOW, RED, SECOND_YELLOW
}
```

---

### 6. User & Auth

```java
public class User {
    private String userId;
    private String email;
    private String phone;
    private String displayName;
    private AuthProvider authProvider;
    private Tier currentTier;
    private List<String> favoriteTeamIds;
    private List<String> favoritePlayerIds;
    private NotificationPrefs notificationPrefs;
    private long createdAt;
    private long lastActiveAt;
}

public enum AuthProvider {
    GOOGLE, PHONE_OTP, EMAIL, APPLE
}

public enum Tier {
    FREE, PREMIUM, PREMIUM_PLUS
}
```

---

### 7. Notification Models (Scalable — Game + Match Level)

```java
//
// Global channel preferences
//
public class NotificationPrefs {
    private boolean pushEnabled;
    private boolean emailEnabled;
    private boolean smsEnabled;
    private boolean quietHoursEnabled;
    private int quietStartHour;        // 23 (11 PM)
    private int quietEndHour;          // 7 (7 AM)
    private String timezone;           // "Asia/Kolkata"
}

//
// Game-level subscription (sport / league / team)
// "Notify me for all IPL matches" or "Notify me for all India cricket"
//
public class GameSubscription {
    private String id;
    private String userId;
    private Sport sport;
    private String leagueId;           // nullable → ALL leagues
    private String teamId;             // nullable → ALL teams
    private Set<AlertType> defaultAlerts;
    private boolean active;
    private long createdAt;
}

//
// Match-level notification (per specific match)
// Created manually by user OR auto-created from GameSubscription
//
public class MatchNotification {
    private String id;
    private String userId;
    private String matchId;
    private Sport sport;
    private Set<AlertType> alerts;
    private SubscriptionSource source;
    private String gameSubscriptionId; // nullable — links back if auto-created
    private boolean active;
    private long createdAt;
}

public enum SubscriptionSource {
    MANUAL,             // user subscribed to this specific match
    AUTO_GAME_SUB       // auto-created when new match matched a GameSubscription
}

//
// What events trigger notifications
//
public enum AlertType {
    // Common
    MATCH_START,
    MATCH_END,
    SCORE_UPDATE,

    // Cricket
    WICKET,
    BOUNDARY,
    OVER_COMPLETE,
    INNINGS_BREAK,
    MILESTONE,

    // Football
    GOAL,
    RED_CARD,
    HALF_TIME,
    PENALTY,

    // Tennis
    SET_WON,
    MATCH_POINT
}

//
// Notification delivery record (audit + retry)
//
public class NotificationLog {
    private String id;
    private String userId;
    private String matchId;
    private AlertType alertType;
    private NotificationChannel channel; // PUSH, EMAIL, SMS
    private DeliveryStatus status;       // PENDING, SENT, FAILED, DELIVERED
    private int retryCount;
    private String errorMessage;
    private long createdAt;
    private long deliveredAt;
}

public enum NotificationChannel {
    PUSH, EMAIL, SMS
}

public enum DeliveryStatus {
    PENDING, SENT, FAILED, DELIVERED
}
```

---

### 8. Subscription & Payments

```java
public class Plan {
    private String planId;
    private String name;               // "Premium Monthly"
    private Tier tier;
    private int priceInPaise;
    private String currency;
    private BillingCycle billingCycle;  // MONTHLY, YEARLY
    private int trialDays;
    private int maxGameSubscriptions;  // Free=1, Premium=5, Plus=unlimited
    private int maxMatchNotifications; // Free=2, Premium=50, Plus=unlimited
    private boolean liveScoresEnabled;
    private boolean adsEnabled;
}

public enum BillingCycle {
    MONTHLY, QUARTERLY, YEARLY
}

public class Subscription {
    private String subscriptionId;
    private String userId;
    private String planId;
    private SubscriptionStatus status;
    private long startDate;
    private long endDate;
    private long nextBillingDate;
    private long trialEndDate;
    private String paymentGatewaySubId; // Razorpay/Stripe subscription ID
    private int failedPaymentAttempts;
    private long lastPaymentAttemptAt;
}

public enum SubscriptionStatus {
    TRIAL,
    ACTIVE,
    GRACE_PERIOD,      // payment failed, retrying (7 days)
    EXPIRED,
    CANCELLED
}

public class PaymentRecord {
    private String paymentId;
    private String subscriptionId;
    private String userId;
    private int amountInPaise;
    private String currency;
    private PaymentStatus status;
    private String gatewayPaymentId;   // Razorpay/Stripe payment ID
    private String gatewayOrderId;
    private long createdAt;
    private long completedAt;
}

public enum PaymentStatus {
    CREATED, AUTHORIZED, CAPTURED, FAILED, REFUNDED
}
```

---

### Complete Model Relationship Map

```
User
 ├── 1:1  NotificationPrefs          (global channel config)
 ├── 1:N  GameSubscription           (sport/league/team level alerts)
 │          └── auto-creates → MatchNotification (on new match)
 ├── 1:N  MatchNotification          (per match alerts)
 │          └── 1:N  NotificationLog (delivery audit)
 ├── 1:N  Subscription               (billing)
 │          └── 1:N  PaymentRecord
 ├── M:N  Team (favorites)
 └── M:N  Player (favorites)

Match
 ├── 1:1  ScoreSummary               (listing view)
 ├── 1:1  SportDetail                (polymorphic detail)
 │          ├── CricketDetail → Innings[] → Over[] → BallEvent[]
 │          ├── FootballDetail → GoalEvent[], CardEvent[]
 │          └── TennisDetail → SetScore[], GameScore
 ├── 1:N  MatchEvent                 (Kafka + WS push)
 │          └── 1:1  SportEvent (polymorphic)
 ├── N:1  League
 ├── N:1  Venue
 └── M:N  Team (via MatchTeam)

League ── 1:N ── Team
Team   ── 1:N ── Player
Plan   ── 1:N ── Subscription
```

---

### Bottlenecks & Mitigations

| # | Bottleneck | Where | Impact | Mitigation |
|---|-----------|-------|--------|------------|
| **B1** | **GameSubscription fan-out on popular sport** | Notification Trigger | A new IPL match triggers notifications for potentially **millions** of cricket subscribers. Single consumer can't process in time. | **Partition by userId hash** in Kafka. Fan-out consumer group with N partitions. Batch Redis lookups with `SMEMBERS` pipeline. Pre-compute subscriber lists during off-peak. |
| **B2** | **MatchNotification auto-creation storm** | DB Writer | New match → millions of `MatchNotification` rows inserted at once. PG write bottleneck. | **Don't persist MatchNotification eagerly.** Keep GameSubscription as the source of truth. Materialize MatchNotification **lazily** — only when user opens the match or when first event fires. Store only in Redis until then. |
| **B3** | **High-frequency events (cricket ball-by-ball)** | Kafka → all consumers | 1 ball every ~30s × hundreds of concurrent matches = high event throughput. Each event triggers cache update + notification check + DB write. | **Batch DB writes** (flush every 1s or 100 events). **Debounce notifications** — for `SCORE_UPDATE` alert, send max 1 push per over, not per ball. Cache updater is fine — Redis handles 100K+ ops/s. |
| **B4** | **WebSocket server memory** | WS Servers | 100K connections × per-connection match subscription state = significant memory per node. | **Offload subscription state to Redis.** WS server only holds socket refs. On score event via pub/sub, server checks Redis for which local connections care. Horizontally scale WS nodes. |
| **B5** | **Redis pub/sub fan-out** | Redis | Single Redis pub/sub channel per match. If 1M users watch IND vs AUS, all WS servers subscribe to same channel — Redis becomes bottleneck. | **Shard pub/sub by WS server group.** Channel per match per WS-server-group: `match:{id}:ws-group-1`. Or use **Redis Streams** instead of pub/sub for backpressure and replay. |
| **B6** | **Overlapping GameSubscription alert resolution** | Notification Trigger | User has 3 GameSubscriptions all matching same match. Need to merge alerts + dedup. Complex per-user computation at fan-out time. | **Pre-merge at subscription write time.** When user adds/updates a GameSubscription, compute effective alerts per sport and cache as `user:{id}:effective_alerts:{sport}` in Redis. Fan-out reads merged result directly. |
| **B7** | **NotificationLog write volume** | PostgreSQL | Every alert × every channel = a log row. 1M users × 3 alerts × 1 channel = 3M rows per event burst. | **Write NotificationLog to Kafka → async bulk insert** to PG or ClickHouse. Don't write synchronously. Retain only 30 days, then archive to cold storage. |
| **B8** | **Upstream API rate limits** | Ingestion Worker | SportRadar/CricAPI have rate limits. Polling 5s across hundreds of matches may exceed quota. | **Prioritize live matches.** Poll live matches every 5s, scheduled matches every 60s, completed matches stop polling. Track rate limit headers and back off dynamically. |

---

### Critical Bottleneck: B1 + B2 Combined (The "IPL Problem")

```
Scenario: New IPL match scheduled
- 5M users have GameSubscription for CRICKET
- 2M users have GameSubscription for IPL specifically

Naive approach:
  → Create 5M MatchNotification rows → PG dies
  → Send 5M push notifications → FCM quota exceeded

Better approach:
  1. DON'T create MatchNotification rows upfront
  2. Store GameSubscription as source of truth
  3. On MATCH_START event:
     a. Kafka consumer partitioned by userId hash (32 partitions)
     b. Each partition handles ~150K users
     c. Batch FCM calls (500 per request)
     d. MatchNotification created lazily in Redis (TTL = match duration)
     e. Persist to PG async via Kafka → DB writer
  
  Timeline: 5M notifications in ~60s across 32 partitions
```

This design keeps the models clean while acknowledging that the **notification fan-out is the hardest scaling problem** in this system. Want to discuss API contracts or Kafka topics next?

User: okay iam alligned with the models.How we will do the code and what design pattern will get used in this ? 

GitHub Copilot: ## Code Structure & Design Patterns

---

### Project Structure (Spring Boot Microservices)

```
sports-platform/
├── common/                          # Shared models, utils
│   ├── models/
│   ├── events/
│   └── exceptions/
│
├── ingestion-service/               # Polls external APIs
├── match-service/                   # Scores, history, standings
├── user-service/                    # Auth, profile, favorites
├── subscription-service/            # Plans, payments, tier mgmt
├── notification-service/            # Push, email, SMS delivery
├── websocket-service/               # Live score push
└── api-gateway/                     # Auth, rate limit, routing
```

---

### Design Patterns Used

---

#### 1. Strategy Pattern — Ingestion Workers (per data source)

**Problem:** Each API (SportRadar, CricAPI, API-Football) has different auth, response format, rate limits. You don't want `if-else` chains.

```java
// Strategy interface
public interface DataSourceAdapter {
    Sport getSport();
    String getSourceName();
    List<RawMatchData> fetchLiveMatches();
    RawMatchData fetchMatchDetail(String sourceMatchId);
}

// Concrete strategies
@Component
public class SportRadarAdapter implements DataSourceAdapter {
    @Override
    public Sport getSport() { return Sport.CRICKET; }

    @Override
    public List<RawMatchData> fetchLiveMatches() {
        // call SportRadar API, map to RawMatchData
    }
}

@Component
public class CricAPIAdapter implements DataSourceAdapter { ... }

@Component
public class ApiFootballAdapter implements DataSourceAdapter { ... }

// Ingestion worker uses all registered strategies
@Service
public class IngestionWorker {

    private final Map<String, DataSourceAdapter> adapters;

    public IngestionWorker(List<DataSourceAdapter> adapterList) {
        this.adapters = adapterList.stream()
            .collect(Collectors.toMap(DataSourceAdapter::getSourceName, a -> a));
    }

    @Scheduled(fixedRate = 5000)
    public void poll() {
        adapters.values().parallelStream().forEach(adapter -> {
            List<RawMatchData> raw = adapter.fetchLiveMatches();
            raw.stream()
                .map(normalizer::normalize)
                .filter(dedupService::isNew)
                .forEach(kafkaProducer::publishMatchEvent);
        });
    }
}
```

**Adding a new sport?** Just create `KabaddiAPIAdapter implements DataSourceAdapter`. Zero changes to `IngestionWorker`.

---

#### 2. Factory Pattern — SportDetail deserialization

**Problem:** Kafka consumer receives a `MatchEvent`. The `sportDetail` payload differs by sport. Need to build the right object.

```java
public interface SportDetailFactory {
    Sport getSport();
    SportDetail fromRawData(Map<String, Object> raw);
}

@Component
public class CricketDetailFactory implements SportDetailFactory {
    @Override
    public Sport getSport() { return Sport.CRICKET; }

    @Override
    public SportDetail fromRawData(Map<String, Object> raw) {
        CricketDetail detail = new CricketDetail();
        detail.setInnings(parseInnings(raw));
        detail.setCurrentRunRate(parseRunRate(raw));
        // ...
        return detail;
    }
}

@Component
public class SportDetailFactoryRegistry {

    private final Map<Sport, SportDetailFactory> factories;

    public SportDetailFactoryRegistry(List<SportDetailFactory> factoryList) {
        this.factories = factoryList.stream()
            .collect(Collectors.toMap(SportDetailFactory::getSport, f -> f));
    }

    public SportDetail create(Sport sport, Map<String, Object> raw) {
        SportDetailFactory factory = factories.get(sport);
        if (factory == null) throw new UnsupportedSportException(sport);
        return factory.fromRawData(raw);
    }
}
```

---

#### 3. Observer Pattern — Kafka Consumers (Fan-out)

**Problem:** A single `MatchEvent` from Kafka needs to trigger 3 independent actions: DB write, cache update, notification check. Classic observer.

```java
// Kafka already implements observer via consumer groups.
// Each consumer group independently processes the same event.

// Consumer Group 1: DB Writer
@KafkaListener(topics = "match.events", groupId = "db-writer")
public class DBWriterConsumer {
    public void consume(MatchEvent event) {
        matchRepository.upsert(event);
    }
}

// Consumer Group 2: Cache Updater
@KafkaListener(topics = "match.events", groupId = "cache-updater")
public class CacheUpdaterConsumer {
    public void consume(MatchEvent event) {
        String liveKey = "match:" + event.getMatchId() + ":live";
        String freeKey = "match:" + event.getMatchId() + ":free";

        redis.set(liveKey, event, Duration.ofSeconds(5));

        // Free tier gets 30s delayed data
        redis.set(freeKey, event, Duration.ofSeconds(35));

        // Pub/sub for WebSocket servers
        redis.publish("match:" + event.getMatchId(), event);
    }
}

// Consumer Group 3: Notification Trigger
@KafkaListener(topics = "match.events", groupId = "notification-trigger")
public class NotificationTriggerConsumer {
    public void consume(MatchEvent event) {
        notificationEvaluator.evaluate(event);
    }
}
```

---

#### 4. Chain of Responsibility — Notification Evaluation Pipeline

**Problem:** When an event arrives, you need to: find subscribers → check alert match → check tier → check quiet hours → check rate limit → send. Each step can short-circuit.

```java
public interface NotificationFilter {
    FilterResult apply(NotificationContext ctx);
}

@Component @Order(1)
public class SubscriberLookupFilter implements NotificationFilter {
    public FilterResult apply(NotificationContext ctx) {
        Set<String> userIds = redis.smembers("match:" + ctx.getMatchId() + ":subscribers");
        if (userIds.isEmpty()) return FilterResult.STOP;
        ctx.setSubscribedUserIds(userIds);
        return FilterResult.CONTINUE;
    }
}

@Component @Order(2)
public class AlertTypeMatchFilter implements NotificationFilter {
    public FilterResult apply(NotificationContext ctx) {
        // Keep only users whose alerts include this event type
        ctx.getSubscribedUserIds().removeIf(userId -> {
            Set<AlertType> alerts = getUserAlerts(userId, ctx.getMatchId());
            return !alerts.contains(ctx.getEventType());
        });
        return ctx.getSubscribedUserIds().isEmpty()
            ? FilterResult.STOP : FilterResult.CONTINUE;
    }
}

@Component @Order(3)
public class QuietHoursFilter implements NotificationFilter { ... }

@Component @Order(4)
public class RateLimitFilter implements NotificationFilter {
    // e.g., max 1 SCORE_UPDATE push per over for cricket
}

@Component @Order(5)
public class TierGateFilter implements NotificationFilter {
    // Free users: max 2 match notifications active
}

// Pipeline executor
@Service
public class NotificationPipeline {

    private final List<NotificationFilter> filters; // auto-sorted by @Order

    public void evaluate(MatchEvent event) {
        NotificationContext ctx = new NotificationContext(event);
        for (NotificationFilter filter : filters) {
            if (filter.apply(ctx) == FilterResult.STOP) return;
        }
        // All filters passed — dispatch
        notificationDispatcher.dispatch(ctx);
    }
}
```

**Adding a new rule?** Create `BlacklistFilter implements NotificationFilter` with `@Order(6)`. No changes to pipeline.

---

#### 5. Strategy Pattern (again) — Notification Dispatch by Channel

```java
public interface NotificationSender {
    NotificationChannel getChannel();
    DeliveryStatus send(String userId, NotificationPayload payload);
}

@Component
public class PushNotificationSender implements NotificationSender {
    @Override
    public NotificationChannel getChannel() { return NotificationChannel.PUSH; }

    @Override
    public DeliveryStatus send(String userId, NotificationPayload payload) {
        // FCM / APNs call
    }
}

@Component
public class EmailSender implements NotificationSender { ... }

@Component
public class SmsSender implements NotificationSender { ... }

@Service
public class NotificationDispatcher {

    private final Map<NotificationChannel, NotificationSender> senders;

    public void dispatch(NotificationContext ctx) {
        for (String userId : ctx.getSubscribedUserIds()) {
            NotificationPrefs prefs = getPrefs(userId);

            if (prefs.isPushEnabled())
                senders.get(PUSH).send(userId, ctx.getPayload());
            if (prefs.isEmailEnabled())
                senders.get(EMAIL).send(userId, ctx.getPayload());
            // ...
        }
    }
}
```

---

#### 6. Template Method — Match Service (Cache-Aside)

```java
public abstract class CacheableService<T> {

    protected abstract String cacheKey(String id);
    protected abstract Duration cacheTtl();
    protected abstract T fetchFromDb(String id);

    public T get(String id) {
        String key = cacheKey(id);
        T cached = redis.get(key);
        if (cached != null) return cached;

        T data = fetchFromDb(id);
        if (data != null) {
            redis.set(key, data, cacheTtl());
        }
        return data;
    }
}

@Service
public class MatchService extends CacheableService<Match> {
    @Override
    protected String cacheKey(String id) { return "match:" + id + ":detail"; }

    @Override
    protected Duration cacheTtl() { return Duration.ofSeconds(10); }

    @Override
    protected Match fetchFromDb(String id) {
        return matchRepository.findById(id);
    }
}
```

---

#### 7. State Machine — Subscription Lifecycle

```java
public class SubscriptionStateMachine {

    private static final Map<SubscriptionStatus, Set<SubscriptionStatus>> TRANSITIONS = Map.of(
        TRIAL,        Set.of(ACTIVE, CANCELLED, EXPIRED),
        ACTIVE,       Set.of(GRACE_PERIOD, CANCELLED),
        GRACE_PERIOD, Set.of(ACTIVE, EXPIRED),
        EXPIRED,      Set.of(ACTIVE),          // user re-subscribes
        CANCELLED,    Set.of(ACTIVE)            // user re-subscribes
    );

    public Subscription transition(Subscription sub, SubscriptionStatus newStatus) {
        Set<SubscriptionStatus> allowed = TRANSITIONS.get(sub.getStatus());
        if (allowed == null || !allowed.contains(newStatus)) {
            throw new InvalidStateTransitionException(sub.getStatus(), newStatus);
        }

        sub.setStatus(newStatus);
        onTransition(sub, newStatus);
        return sub;
    }

    private void onTransition(Subscription sub, SubscriptionStatus newStatus) {
        switch (newStatus) {
            case ACTIVE -> {
                redis.set("user:" + sub.getUserId() + ":tier", sub.getPlanTier());
                sub.setNextBillingDate(calculateNextBilling(sub));
            }
            case GRACE_PERIOD -> {
                sub.setFailedPaymentAttempts(sub.getFailedPaymentAttempts() + 1);
                // schedule retry in 2 days
            }
            case EXPIRED -> {
                redis.set("user:" + sub.getUserId() + ":tier", Tier.FREE);
                // downgrade: deactivate excess GameSubscriptions
            }
        }
    }
}
```

---

### Pattern Summary

| Pattern | Where | Why |
|---------|-------|-----|
| **Strategy** | Ingestion adapters, Notification senders | Swap implementations without touching consumers |
| **Factory** | SportDetail creation | Build correct polymorphic object by sport |
| **Observer** | Kafka consumer groups | Fan-out events to independent processors |
| **Chain of Responsibility** | Notification evaluation pipeline | Composable filter chain, easy to extend |
| **Template Method** | Cache-aside in services | Reusable cache-hit/miss logic |
| **State Machine** | Subscription lifecycle | Enforced valid transitions, side-effects on transition |
| **Builder** (implicit) | Complex objects like `CricketDetail`, `MatchEvent` | Clean construction of deeply nested models |

---

### What's NOT Needed

| Anti-pattern | Why skip |
|---|---|
| Singleton | Spring beans are singleton by default |
| Abstract Factory | Factory + Strategy covers all polymorphism needs |
| Decorator | Chain of Responsibility is cleaner for the notification pipeline |
| Command | Kafka events already encapsulate commands |

Want to move to **API contracts**, **Kafka topic design**, or **DB schema** next?
