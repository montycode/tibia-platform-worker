# Tibia Platform Worker

Background job processor using BullMQ.

## Queues

| Queue | Schedule | Description |
|-------|----------|-------------|
| `respawn-expiration` | Every 30s | Expire overdue respawn reservations |
| `embed-refresh` | On-demand | Signal embed refresh after state changes |
| `tibia-sync` | Daily 6:00 AM | Sync linked Tibia characters |

## Setup

```bash
cp .env.example .env
npm install
npm run start:dev
```

Requires Redis and the API running.
