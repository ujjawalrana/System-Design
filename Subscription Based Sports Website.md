## Question

Design subscription-based sports website which can display scores, game status, history for any games.



## Deep Dive: Entity Design

I'll model these as Java domain objects with all the relationships, enums, embedded value objects, and extensibility hooks.

---

### 1. Entity Map (Complete)

```
                        ┌───────────┐
                        │   Sport   │
                        └─────┬─────┘
                              │
                        ┌─────▼─────┐
                   ┌────┤  League   ├───┐
                   │    └────┬-─────┘   │
                   │         │          │
             ┌─────▼───┐ ┌───▼───┐ ┌────▼──────┐
             │ Season  │ │ Team  │ │ Standing  │
             └────┬────┘ └──┬──┬─┘ └───────────┘
                  │         │  │
             ┌────▼─────┐   │  │
             │  Match   │◄──┘  │
             └┬───┬───┬─┘      │
              │   │   │   ┌────▼─────────────┐
              │   │   │   │ PlayerTeamSeason │
              │   │   │   └──┬──────────┬────┘
              │   │   │      │          │
              ▼   ▼   ▼      ▼          ▼
        Event Score Inning Player     Team
```

---

### 2. Value Objects (Immutable, no identity)

These are **not entities** — they're reusable building blocks embedded inside entities.

```java
// Score representation — can't be an int (cricket: "245/8", tennis: "6-4")
public record Score(
    String display,        // "245/8 (42.3 ov)" — what users see
    int primary,           // 245 — for sorting/comparison
    int secondary          // 8 (wickets) or 0 if not applicable
) {
    public static Score of(String display, int primary, int secondary) {
        return new Score(display, primary, secondary);
    }
    public static Score football(int goals) {
        return new Score(String.valueOf(goals), goals, 0);
    }
    public static Score cricket(int runs, int wickets, String overs) {
        return new Score(runs + "/" + wickets + " (" + overs + " ov)", runs, wickets);
    }
}

// Time within a match — sport-agnostic
public record MatchTime(
    String display,        // "73'" or "18.4" (overs) — what users see
    int sortKey            // monotonic int for ordering events: minute*10 or ball_number
) implements Comparable<MatchTime> {
    @Override
    public int compareTo(MatchTime o) { return Integer.compare(this.sortKey, o.sortKey); }
}

// Audit fields — embedded in every entity
@Embeddable
public class Audit {
    private Instant createdAt;
    private Instant updatedAt;
    private Instant deletedAt;   // soft delete

    @PrePersist
    void onCreate() { createdAt = updatedAt = Instant.now(); }

    @PreUpdate
    void onUpdate() { updatedAt = Instant.now(); }

    public boolean isDeleted() { return deletedAt != null; }
    public void softDelete() { deletedAt = Instant.now(); }
}
```

**Why records?** Immutable, concise, no room for bugs. Score is a value — two Score objects with the same values *are* equal. They have no database identity.

---

### 3. Enums (Closed sets, behavior-bearing)

```java
public enum MatchStatus {
    SCHEDULED,
    LIVE,
    COMPLETED,
    POSTPONED,
    ABANDONED,
    CANCELLED;

    public boolean isTerminal() {
        return this == COMPLETED || this == ABANDONED || this == CANCELLED;
    }
    public boolean isActive() {
        return this == LIVE;
    }
    public boolean isUpcoming() {
        return this == SCHEDULED || this == POSTPONED;
    }
}

public enum SportCategory {
    TEAM,           // football, cricket, basketball
    INDIVIDUAL,     // tennis singles, athletics
    DUAL            // tennis doubles, badminton doubles
}

public enum SubscriptionTier {
    FREE(0),
    BASIC(1),
    PREMIUM(2);

    private final int level;
    SubscriptionTier(int level) { this.level = level; }

    public boolean hasAccessTo(SubscriptionTier required) {
        return this.level >= required.level;
    }
}

public enum SubscriptionStatus {
    ACTIVE,
    EXPIRED,
    CANCELLED,
    PAYMENT_PENDING;

    public boolean isUsable() { return this == ACTIVE; }
}
```

**Why behavior in enums?** `tier.hasAccessTo(PREMIUM)` is cleaner and safer than `tier.ordinal() >= PREMIUM.ordinal()` scattered across codebase.

---

### 4. Core Entities

#### 4.1 Sport

```java
@Entity
@Table(name = "sport")
public class Sport {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Short id;

    @Column(nullable = false, unique = true, length = 50)
    private String name;

    @Column(nullable = false, unique = true, length = 50)
    private String slug;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private SportCategory category;

    // Sport-specific configuration — drives UI rendering + event processing
    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb", nullable = false)
    private SportConfig config;

    private boolean isActive = true;

    @Embedded
    private Audit audit = new Audit();

    @OneToMany(mappedBy = "sport", fetch = FetchType.LAZY)
    private List<League> leagues;
}

// Typed config, NOT raw Map<String, Object>
public record SportConfig(
    String scoringUnit,                // "runs", "goals", "points"
    List<String> periods,              // ["innings_1","innings_2"] or ["first_half","second_half"]
    int maxPeriods,
    boolean hasOvers,
    List<String> eventTypes            // ["GOAL","CARD",...] — drives validation
) {
    public boolean isValidEventType(String type) {
        return eventTypes.contains(type);
    }
}
```

**Why `SportConfig` is a typed record, not `Map<String,Object>`?**  
Raw maps give you no compile-time safety. `config.get("scroingUnit")` — typo, silent null. `config.scoringUnit()` — compile error.

---

#### 4.2 League & Season

```java
@Entity
@Table(name = "league", uniqueConstraints = @UniqueConstraint(columns = {"sport_id", "slug"}))
public class League {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "sport_id", nullable = false)
    private Sport sport;

    @Column(nullable = false, length = 100)
    private String name;

    @Column(nullable = false, length = 100)
    private String slug;

    @Column(length = 3)
    private String country;          // ISO 3166-1 alpha-3, null = international

    private String logoUrl;
    private short tier = 1;
    private boolean isActive = true;

    @Embedded
    private Audit audit = new Audit();

    @OneToMany(mappedBy = "league", fetch = FetchType.LAZY)
    private List<Season> seasons;

    // Business method
    public Optional<Season> currentSeason() {
        return seasons.stream().filter(Season::isCurrent).findFirst();
    }
}

@Entity
@Table(name = "season", uniqueConstraints = @UniqueConstraint(columns = {"league_id", "name"}))
public class Season {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "league_id", nullable = false)
    private League league;

    @Column(nullable = false, length = 50)
    private String name;              // "2025-26", "IPL 2026"

    @Column(nullable = false)
    private LocalDate startDate;

    private LocalDate endDate;

    private boolean isCurrent = false;

    @Column(length = 20)
    private String status = "UPCOMING";  // UPCOMING | ACTIVE | COMPLETED

    @Embedded
    private Audit audit = new Audit();

    @OneToMany(mappedBy = "season", fetch = FetchType.LAZY)
    private List<Match> matches;

    @OneToMany(mappedBy = "season", fetch = FetchType.LAZY)
    private List<Standing> standings;
}
```

---

#### 4.3 Team & Player

```java
@Entity
@Table(name = "team")
public class Team {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @Column(nullable = false, length = 100)
    private String name;

    @Column(length = 10)
    private String shortName;         // "CSK", "MUN", "LAL"

    @Column(nullable = false, unique = true, length = 100)
    private String slug;

    private String logoUrl;

    @Column(length = 3)
    private String country;

    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb")
    private Map<String, Object> metadata;  // { "home_ground": "...", "founded": 1878 }

    private boolean isActive = true;

    @Embedded
    private Audit audit = new Audit();

    // Teams participate in seasons (N:M)
    @OneToMany(mappedBy = "team", fetch = FetchType.LAZY)
    private List<PlayerTeamSeason> roster;
}

@Entity
@Table(name = "player")
public class Player {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @Column(nullable = false, length = 100)
    private String name;

    @Column(nullable = false, unique = true, length = 100)
    private String slug;

    private LocalDate dateOfBirth;

    @Column(length = 3)
    private String nationality;

    private String photoUrl;

    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb")
    private Map<String, Object> metadata;
    // Cricket: { "batting_style": "RHB", "bowling_style": "Right-arm fast" }
    // Football: { "preferred_foot": "left", "position": "LW" }

    private boolean isActive = true;

    @Embedded
    private Audit audit = new Audit();
}

// Junction entity — models "Player X plays for Team Y in Season Z"
@Entity
@Table(name = "player_team_season",
       uniqueConstraints = @UniqueConstraint(columns = {"player_id", "season_id"}))
public class PlayerTeamSeason {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Integer id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "player_id", nullable = false)
    private Player player;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "team_id", nullable = false)
    private Team team;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "season_id", nullable = false)
    private Season season;

    private Short jerseyNo;

    @Column(length = 30)
    private String role;              // "BATSMAN", "GOALKEEPER"

    private boolean isCaptain = false;
}
```

**Why `PlayerTeamSeason` instead of direct `Player → Team`?** Players transfer. Dhoni was in CSK in IPL 2023, but if he moved (hypothetically), the history must survive. Every relationship is **scoped to a season**.

---

#### 4.4 Match (The Heart)

```java
@Entity
@Table(name = "match")
public class Match {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "season_id", nullable = false)
    private Season season;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "home_team_id")
    private Team homeTeam;            // nullable for individual sports

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "away_team_id")
    private Team awayTeam;

    @Column(length = 200)
    private String venue;

    @Column(nullable = false)
    private Instant scheduledAt;

    private Instant startedAt;
    private Instant endedAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private MatchStatus status = MatchStatus.SCHEDULED;

    // --- Denormalized for reads ---
    @Embedded
    @AttributeOverrides({
        @AttributeOverride(name = "display", column = @Column(name = "home_score_display")),
        @AttributeOverride(name = "primary", column = @Column(name = "home_score_primary")),
        @AttributeOverride(name = "secondary", column = @Column(name = "home_score_secondary"))
    })
    private Score homeScore;

    @Embedded
    @AttributeOverrides({
        @AttributeOverride(name = "display", column = @Column(name = "away_score_display")),
        @AttributeOverride(name = "primary", column = @Column(name = "away_score_primary")),
        @AttributeOverride(name = "secondary", column = @Column(name = "away_score_secondary"))
    })
    private Score awayScore;

    private String resultSummary;     // "India won by 5 wickets"

    // Sport-specific live state — THE extensibility point
    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb")
    private Map<String, Object> matchState;

    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb")
    private Map<String, Object> metadata;   // toss, weather, referee

    @Version
    private int version;              // optimistic locking

    @Embedded
    private Audit audit = new Audit();

    // --- Children ---
    @OneToMany(mappedBy = "match", fetch = FetchType.LAZY, cascade = CascadeType.ALL)
    @OrderBy("sortKey ASC")
    private List<MatchEvent> events;

    @OneToMany(mappedBy = "match", fetch = FetchType.LAZY)
    private List<MatchScore> scores;

    // --- Domain behavior ---

    public void start() {
        if (status != MatchStatus.SCHEDULED && status != MatchStatus.POSTPONED)
            throw new IllegalStateException("Cannot start match in status: " + status);
        this.status = MatchStatus.LIVE;
        this.startedAt = Instant.now();
    }

    public void complete(String resultSummary) {
        if (status != MatchStatus.LIVE)
            throw new IllegalStateException("Cannot complete match in status: " + status);
        this.status = MatchStatus.COMPLETED;
        this.endedAt = Instant.now();
        this.resultSummary = resultSummary;
    }

    public void postpone() {
        if (status.isTerminal())
            throw new IllegalStateException("Cannot postpone a terminal match");
        this.status = MatchStatus.POSTPONED;
    }

    public void updateScore(Score home, Score away) {
        this.homeScore = home;
        this.awayScore = away;
    }

    public boolean involves(Team team) {
        return (homeTeam != null && homeTeam.equals(team))
            || (awayTeam != null && awayTeam.equals(team));
    }
}
```

**Key design decisions in Match:**

| Decision | Why |
|---|---|
| `Score` as embedded value object | Not a separate table; always fetched with match. Avoids join. |
| `@Version` | Optimistic locking. Two concurrent score updates → one retries. |
| `matchState` as `Map` | Only place raw map is justified — structure varies per sport AND per phase within a sport. |
| State transitions as methods | `match.start()` enforces valid transitions. You can't "complete" a scheduled match. |
| `@OrderBy("sortKey")` on events | Events always come back in chronological order. No caller should sort. |

---

#### 4.5 MatchEvent

```java
@Entity
@Table(name = "match_event")
public class MatchEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "match_id", nullable = false)
    private Match match;

    @Column(nullable = false, length = 30)
    private String eventType;         // "GOAL", "WICKET", "CARD" — validated against sport.config

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "team

