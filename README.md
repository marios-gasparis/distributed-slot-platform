# 🎰 Fruiting — Distributed Slot-Game Platform

A distributed systems project featuring a **Java backend** with a Master–Worker–Reducer architecture and an **Android client** that lets players browse, filter, and play themed slot games in real time.

> **University Project** — Distributed Systems Course  
> Built with plain Java sockets (no frameworks) and Android (Material Design 3).

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Backend Setup](#backend-setup)
  - [Android Setup](#android-setup)
- [Game Assets](#game-assets)
- [Screenshots](#screenshots)
- [Known Limitations](#known-limitations)
- [License](#license)

---

## Overview

**Fruiting** is a multi-tier distributed application that simulates a slot-game casino platform. The backend distributes game data across multiple worker nodes using **consistent hashing**, supports **active replication** for fault tolerance, and aggregates distributed search/profit queries through a **MapReduce-style pipeline**. The Android client provides a polished Material Design UI for players to register, search games with filters, and play an animated 3-reel slot machine.

---

## Architecture

```
┌──────────────┐         ┌──────────────┐
│  Android App │────────▶│    Master    │
│  (TCP Client)│◀────────│  (Port 8080) │
└──────────────┘         └──────┬───────┘
                                │
                    ┌───────────┼───────────┐
                    ▼           ▼           ▼
             ┌──────────┐ ┌──────────┐ ┌──────────┐
             │ Worker 1 │ │ Worker 2 │ │ Worker N │
             │ (Primary)│ │ (Replica)│ │   ...    │
             └────┬─────┘ └────┬─────┘ └──────────┘
                  │             │
                  ▼             ▼
             ┌──────────────────────┐      ┌────────────┐
             │       Reducer       │      │ SRG Server │
             │    (Port 8090)      │      │ (Port 9000)│
             └──────────────────────┘      └────────────┘
```

| Component | Role |
|---|---|
| **Master** | Central coordinator. Routes requests via consistent hashing, manages player accounts, handles failover, and replicates mutations to replica workers. |
| **Worker** | Stores game data in-memory. Processes CRUD operations, search queries (map phase), game plays, and profit tracking. |
| **Reducer** | Aggregates partial results from all workers (reduce phase) with a configurable timeout for fault tolerance. Sends merged results back to Master. |
| **SRG Server** | Secure Random Generator. Provides cryptographically verified random numbers for fair game outcomes using SHA-256 and a producer-consumer buffer. |
| **Android App** | Player-facing client with registration/login, game search with filters, and an animated slot-machine UI. Communicates over raw TCP sockets. |

---

## Features

### Backend
- **Consistent hashing** for deterministic data routing to workers  
- **Active replication** — mutations (add/edit/remove) are synced to a replica worker; profit deltas from gameplay are also propagated  
- **Automatic failover** — if a primary worker is unreachable, requests are routed to the replica with a 3-second timeout  
- **MapReduce search** — search queries are broadcast to all workers (map), aggregated by the Reducer with deduplication (reduce), and returned to the client  
- **Provably fair RNG** — the SRG server uses a bounded producer-consumer buffer and SHA-256 hashing to verify random outcomes  
- **Risk-based multiplier tables** — Low / Medium / High risk profiles with different payout distributions and jackpot multipliers (10x / 20x / 40x)  
- **Manager Console** — CLI tool for administrators to add/remove/edit games and view profit analytics per game, provider, or player  
- **Player Console** — CLI tool for testing player workflows (search, play, add balance)  

### Android Client
- **Material Design 3** UI with edge-to-edge display  
- **Registration & Login** with SHA-256 password hashing  
- **Game search** with multi-criteria filters (risk level, bet range, star rating, bet category)  
- **Game cards** displaying cover image, provider, bet range, risk level, star rating, and jackpot multiplier  
- **Local text search** with real-time filtering by game name or provider  
- **Animated 3-reel slot machine** with 4 visual themes (Fruit, Nature, Vegas, Gems) — outcome-driven symbol targeting and golden win frames  
- **Balance management** — add funds and track winnings in real time  
- **LRU bitmap caching** for game cover images  

---

## Tech Stack

| Layer | Technology |
|---|---|
| Backend | Java 11+, raw TCP sockets (`java.net`), Java serialization |
| Android | Android SDK 26+, Java 11, Material Components, RecyclerView, ConstraintLayout |
| Hashing | SHA-256 (`java.security.MessageDigest`) |
| Build (Android) | Gradle |
| Build (Backend) | IntelliJ IDEA project (standard javac compilation) |

---

## Project Structure

```
DistSystems/
├── BackendProject/
│   ├── asset/                          # Game definitions (JSON + cover images)
│   │   ├── fruit_bonanza/
│   │   │   ├── fruit_bonanza.json
│   │   │   └── fruit_bonanza.png
│   │   ├── cyber_city_slots/
│   │   ├── galactic_gold/
│   │   ├── jungle_quest/
│   │   ├── mega_gem_spins/
│   │   ├── mystic_dragon/
│   │   ├── neon_nights/
│   │   └── sphinx_spins/
│   └── src/
│       ├── server/
│       │   ├── Master.java             # Central coordinator & router
│       │   ├── Worker.java             # Data node & game logic
│       │   ├── Reducer.java            # MapReduce aggregator
│       │   └── SRGServer.java          # Secure Random Generator
│       ├── domain/
│       │   ├── Game.java               # Game entity (Serializable)
│       │   └── Player.java             # Player entity (Serializable)
│       ├── console/
│       │   ├── ManagerConsole.java      # Admin CLI
│       │   └── DummyPlayerConsole.java  # Player CLI (testing)
│       └── util/
│           ├── Constants.java          # Network config (IPs & ports)
│           └── JsonParser.java         # Lightweight JSON parser
│
└── AndroidProject/
    └── app/src/main/
        ├── java/gr/distsystems/fruiting/
        │   ├── ui/
        │   │   ├── MainActivity.java       # Login / Registration
        │   │   ├── SearchActivity.java     # Game browsing & filters
        │   │   └── PlayActivity.java       # Slot machine gameplay
        │   ├── adapter/
        │   │   ├── GameAdapter.java        # RecyclerView adapter for game cards
        │   │   └── ReelAdapter.java        # Slot reel adapter (infinite scroll)
        │   ├── network/
        │   │   ├── TCPClient.java          # Socket-based API client
        │   │   └── NetworkCallback.java    # Async callback interface
        │   └── util/
        │       ├── Constants.java          # Server IP/port config
        │       ├── GameThemeManager.java   # Symbol sets for 4 slot themes
        │       └── Hash.java              # SHA-256 utility
        └── res/
            ├── layout/                     # XML layouts (6 screens + 1 item)
            └── drawable/                   # 30+ slot symbol assets (4 themes)
```

---

## Getting Started

### Prerequisites

- **Java 11+** (JDK)  
- **Android Studio** (for the Android project)  
- Multiple machines or terminals for running distributed backend nodes (can also run locally using `localhost`)

### Backend Setup

1. **Configure network addresses** in [`BackendProject/src/util/Constants.java`](BackendProject/src/util/Constants.java):
   ```java
   public static String MASTER_IP  = "localhost";  // or your LAN IP
   public static int    MASTER_PORT = 8080;
   public static String REDUCER_IP = "localhost";
   public static int    REDUCER_PORT = 8090;
   public static String SRG_IP     = "localhost";
   public static int    SRG_PORT   = 9000;
   ```

2. **Compile** all Java files:
   ```bash
   javac -d out src/**/*.java
   ```

3. **Start the nodes** (each in a separate terminal):
   ```bash
   # Terminal 1 — SRG Server
   java -cp out server.SRGServer

   # Terminal 2 — Reducer
   java -cp out server.Reducer

   # Terminal 3 — Worker 1
   java -cp out server.Worker localhost 7001

   # Terminal 4 — Worker 2
   java -cp out server.Worker localhost 7002

   # Terminal 5 — Master (pass worker addresses)
   java -cp out server.Master localhost-7001 localhost-7002
   ```

4. **Add games** using the Manager Console:
   ```bash
   java -cp out console.ManagerConsole
   # Select option 1, then enter the game folder name (e.g., "fruit_bonanza")
   ```

### Android Setup

1. Open `AndroidProject/` in **Android Studio**.
2. Update the server IP in [`Constants.java`](AndroidProject/app/src/main/java/gr/distsystems/fruiting/util/Constants.java):
   ```java
   public static String SERVER_IP   = "10.0.2.2";  // emulator → host
   public static int    SERVER_PORT  = 8080;
   ```
3. Build and run on an emulator or physical device (API 26+).

---

## Game Assets

Each game is defined by a JSON file and an optional PNG cover image inside `BackendProject/asset/<game_name>/`:

```json
{
    "id": 1,
    "GameName": "Fruit Bonanza",
    "ProviderName": "NetEnt",
    "Stars": 4,
    "NoOfVotes": 15,
    "MinBet": 0.1,
    "MaxBet": 20,
    "RiskLevel": "low",
    "Theme": "fruit",
    "HashKey": "secret_fruit_123"
}
```

**8 pre-configured games** are included: Fruit Bonanza, Cyber City Slots, Galactic Gold, Jungle Quest, Mega Gem Spins, Mystic Dragon, Neon Nights, and Sphinx Spins.

---

## Screenshots

| Game Catalog | Slot Machine |
|:---:|:---:|
| ![Game Catalog](screenshots/search_screen.png) | ![Slot Machine](screenshots/play_screen.png) |

- **Game Catalog** — Browse games in a card grid with cover art, provider, risk level, star rating, bet range, and jackpot info. Filter by risk, bet category, or rating.
- **Slot Machine** — 3-reel animated slot with themed symbols, outcome-driven targeting, golden win frames, and real-time balance tracking.

---

## Known Limitations

- **5-star rating system** — the UI includes a rating bar but the rating submission is not yet connected to the backend  
- **In-memory storage** — all game data and player accounts are stored in RAM; restarting a node loses its data  
- **No persistent database** — by design for the distributed systems course; a real deployment would add a persistence layer  
- **Java serialization** — used for simplicity but not suitable for production (security and cross-language compatibility)  
- **Hardcoded IPs** — network addresses are configured via constants files rather than a dynamic service registry  

---

## License

This project was developed for educational purposes as part of a university Distributed Systems course.
