# LoopTalk

## Distributed Real-Time Messaging App

LoopTalk is a distributed real-time messaging platform built as an Nx monorepo using NestJS, Kafka, RabbitMQ, Redis, PostgreSQL, MongoDB, and Socket.IO. It supports realtime messaging, group conversations, presence, delivery receipts, and asynchronous event processing.

It contains both the backend platform and the starting point for the LoopTalk
frontend application.

## What it does

- Signup and login with JWT authentication
- User directory and user search
- Direct and group conversations
- Realtime Socket.IO messaging across multiple gateway instances
- Message states: sent, delivered, and seen
- Online/offline presence and typing indicators
- Message history, unread counts, and per-user hidden conversations
- Photo/file uploads for chat attachments
- Kafka-backed bulk, idempotent MongoDB writes for messages and receipts
- Health checks and Prometheus metrics

## Architecture

```text
Browser
  |-- HTTP REST + JWT --> API gateway --> RabbitMQ --> user-service --> PostgreSQL
  |                                      |
  |                                      +--> chat-service --> MongoDB
  |
  +-- Socket.IO + JWT --> realtime-gateway --> Redis (presence + Socket.IO adapter)
                                      |
                                      +--> Kafka --> chat-service (bulk storage)
                                                |
                                                +--> realtime-gateway (fanout)
```

The browser first logs in through the API gateway and receives a JWT. It then
opens a separate Socket.IO connection to the realtime gateway using that same
JWT. The API gateway does not proxy WebSocket traffic.

## Services

| Service | Default port | Responsibility | Storage / transport |
| --- | ---: | --- | --- |
| `api-gateway` | 3000 | Public REST API, login, JWT-protected chat and upload endpoints | RabbitMQ clients |
| `user-service` | — | User creation, lookup, search, and deletion | PostgreSQL, RabbitMQ |
| `chat-service` | 3002 | Conversations, history, unread counts, receipt storage | MongoDB, Redis, Kafka, RabbitMQ |
| `realtime-gateway` | 3001 | Socket.IO authentication, live delivery, presence, typing, receipts | Redis, Kafka, RabbitMQ |
| `LoopTalk frontend` | 4200 | Browser application starter and manual end-to-end test client | HTTP REST, Socket.IO |

## LoopTalk frontend

The LoopTalk frontend is the current browser application starter. Today it is
a lightweight HTML, CSS, and JavaScript application used to exercise the
backend end to end. Its current Nx project name is `@org/social-test-client`
and its source lives in `apps/social-test-client`; those technical names can be
renamed later without changing the LoopTalk product name. It already supports:

- Signup, login, and JWT session handling
- User directory and starting direct or group conversations
- Conversation list, message history, unread counts, and hiding chats
- Socket.IO authentication and realtime messages
- Photos and file attachments
- Online/offline presence, typing indicators, and message status updates
- Sent, delivered, and seen receipts

It is intended to grow into the full LoopTalk application: a polished,
responsive messaging experience for private and group chat, user discovery,
attachments, presence, notifications, and multi-device realtime use. The
backend API and Socket.IO contract described below are the foundation for that
frontend.

The production frontend will be a separate **Next.js application** in this Nx
workspace. The current browser starter is useful for testing the backend, but
it is not the final LoopTalk frontend.

## Realtime message flow

1. The frontend emits `chat.send` to the realtime gateway.
2. The gateway verifies the socket JWT and conversation membership.
3. The gateway publishes the message to Kafka, keyed by `conversationId`.
4. The chat service consumes Kafka events and writes messages in MongoDB bulk
   operations.
5. The realtime gateway consumes the same event and emits the message to each
   recipient's `user:<id>` room through the Redis Socket.IO adapter.
6. A recipient emits `chat.delivered` or `chat.seen`; those receipts travel
   through Kafka, are stored in MongoDB, and are sent back to the original
   sender.

This allows users connected to different realtime-gateway instances to chat in
realtime while avoiding one MongoDB write per incoming socket event.

## Local requirements

- Node.js and npm
- Docker Desktop

Docker supplies Kafka, Redis, RabbitMQ, PostgreSQL, and MongoDB locally.

## Local setup

Install dependencies:

```sh
npm install
```

Create local environment files from the examples:

```sh
cp apps/api-gateway/.env.example apps/api-gateway/.env
cp apps/chat-service/.env.example apps/chat-service/.env
cp apps/realtime-gateway/.env.example apps/realtime-gateway/.env
```

Create a root `.env` for `user-service` with your local PostgreSQL values:

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_USERNAME=myuser
DB_PASSWORD=mypassword
DB_NAME=roomdatabase
RABBITMQ_URL=amqp://localhost:5672
USER_QUEUE=user_queue
```

Use one identical value for `JWT_SECRET` in API gateway, chat service, and
realtime gateway. Use one identical, separate value for
`MESSAGE_RECEIPT_SECRET` in chat service and realtime gateway.

Start local infrastructure and create Kafka topics:

```sh
docker compose -f compose.local.yml up -d
docker compose -f compose.local.yml up kafka-init
```

Start all backend services:

```sh
npm exec nx -- run-many -t serve -p @org/user-service @org/chat-service @org/api-gateway @org/realtime-gateway --parallel=4
```

Start the LoopTalk frontend in another terminal:

```sh
npm exec nx -- serve @org/social-test-client
```

Open <http://localhost:4200>. Use a private window or another browser profile
to sign in as a second user and test both sides of a LoopTalk conversation.

## Product feature tracker

Use this as the LoopTalk build checklist. `[x]` means the starter already has
the feature. `[ ]` means it still needs product/design/engineering work.

### Frontend: Next.js application

- [ ] Create the LoopTalk Next.js app in the Nx workspace
- [ ] Configure frontend environment values for the API and Socket.IO URLs
- [ ] Choose and configure the UI system, design tokens, fonts, and icons
- [ ] Build public pages: landing page, login, signup, reset password, and legal pages
- [ ] Build authenticated layout: navigation, profile menu, loading states, and error boundaries
- [ ] Build user directory, search, and start-conversation UI
- [ ] Build conversation list, unread badges, last-message preview, and search
- [ ] Build direct and group chat screens with message pagination
- [ ] Build the message composer: text, emoji, attachments, retry, and upload progress
- [ ] Connect Socket.IO lifecycle: connect, reconnect, disconnect, and error UI
- [ ] Render sent, delivered, seen, presence, and typing states in the UI
- [ ] Build group management, profile, settings, notification, and privacy screens
- [ ] Add browser push notification permission and notification UX
- [ ] Add responsive mobile/tablet/desktop layouts
- [ ] Add dark mode, accessibility, localisation, timezone formatting, and RTL support
- [ ] Add offline/reconnect UX, queued sends, and sync conflict handling
- [ ] Add frontend unit, component, integration, and end-to-end tests

### Backend: identity and account security

- [x] Email-and-password signup
- [x] Email-and-password login with JWT access token
- [x] User directory and user search
- [x] Basic role-based route protection
- [ ] OAuth sign-in and account linking: Google, Apple, GitHub, and others
- [ ] Refresh tokens, token rotation, and logout from one/all devices
- [ ] Email verification
- [ ] Forgot-password and reset-password flow
- [ ] Change-password flow
- [ ] Multi-factor authentication
- [ ] Device/session management and suspicious-login alerts
- [ ] Account deletion, export, and privacy controls

### Backend: profiles and social features

- [ ] Profile pages, avatars, bios, and usernames/handles
- [ ] Profile editing and avatar image processing
- [ ] User blocking and unblocking
- [ ] User reporting, moderation queues, and admin tools
- [ ] Contacts, friends/following, invitations, and privacy rules

### Backend: conversations and messages

- [x] Direct conversations
- [x] Group conversations
- [x] Conversation list, last-message preview, unread count, and history
- [x] Hide a conversation for one user without deleting it for others
- [x] Realtime text messages across gateway instances
- [x] Photo and file attachments
- [x] Sent, delivered, and seen receipts
- [x] Presence and typing indicators
- [ ] Add/remove group members
- [ ] Group administrators, ownership transfer, permissions, and settings
- [ ] Rename groups and change group images
- [ ] Edit and delete messages
- [ ] Reply/quote messages, forward messages, pin messages, and reactions
- [ ] Mentions, hashtags, message links, and link previews
- [ ] Message search, filters, media gallery, and shared-file browser
- [ ] Message retention, disappearing messages, and archive controls
- [ ] Voice messages, polls, location sharing, and contact sharing
- [ ] Audio/video calls and screen sharing

### Backend: notifications and delivery

- [x] Live Socket.IO events while the user is connected
- [ ] Browser push notifications for offline users
- [ ] Mobile push notifications for iOS and Android
- [ ] Email notifications where appropriate
- [ ] Notification preferences per user and per conversation
- [ ] Read/receipt privacy controls

### Backend: attachment and media platform

- [x] Local photo/file upload endpoint with access-token protection
- [ ] Object storage, such as S3, R2, or GCS, instead of local disk
- [ ] CDN delivery, signed URLs, thumbnail generation, and image optimisation
- [ ] Antivirus/malware scanning and content-type validation pipeline
- [ ] Attachment quotas, retention rules, and storage-cost reporting

### Backend: reliability, security, and operations

- [x] Kafka event flow, idempotent bulk MongoDB storage, and dead-letter topic
- [x] Redis-backed Socket.IO scaling, presence, and membership caching
- [x] Health endpoints, Prometheus metrics, Kubernetes manifests, and load-test tooling
- [ ] REST API rate limits, abuse controls, CAPTCHA, and IP/device throttling
- [ ] API versioning policy, OpenAPI/Swagger documentation, and SDKs
- [ ] Centralized structured logs, distributed tracing, dashboards, and alerts
- [ ] Kafka consumer-lag, dead-letter, database-latency, and error-rate alerts
- [ ] Automated database backups, restore drills, retention, and disaster recovery
- [ ] CI/CD, image registry, secret manager integration, and separate staging/production environments
- [ ] Infrastructure-as-code for cloud resources
- [ ] Dependency scanning, security tests, penetration testing, and threat modelling
- [ ] End-to-end browser tests and contract tests for REST and Socket.IO
- [ ] Regular high-scale load, soak, and failure-recovery tests

## Main HTTP endpoints

All API-gateway endpoints are under `/api/v1`.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/auth/signup` | Create a user and return a JWT |
| `POST` | `/api/v1/auth/login` | Sign in and return a JWT |
| `GET` | `/api/v1/user/directory` | List/search users that can be added to a chat |
| `POST` | `/api/v1/chat/conversations` | Create or reopen a direct chat, or create a group |
| `GET` | `/api/v1/chat/conversations` | Get the current user's conversation list |
| `GET` | `/api/v1/chat/conversations/:conversationId/messages` | Get message history; supports `limit` and `before` |
| `DELETE` | `/api/v1/chat/conversations/:conversationId` | Hide a conversation for the current user |
| `POST` | `/api/v1/chat/uploads/photos` | Upload an image attachment |
| `POST` | `/api/v1/chat/uploads/files` | Upload a file attachment |

Protected HTTP endpoints require:

```http
Authorization: Bearer <access_token>
```

## Socket.IO events

Connect to the `/chat` namespace using the JWT:

```ts
const socket = io('http://localhost:3001/chat', {
  transports: ['websocket'],
  auth: { token: accessToken },
});
```

| Frontend emits | Purpose |
| --- | --- |
| `chat.join` | Join a conversation's temporary room for typing events |
| `chat.open` / `chat.close` | Mark the conversation currently visible in this browser tab |
| `chat.send` | Send a message or attachment metadata |
| `chat.typing` | Start/stop typing indicator |
| `chat.delivered` | Confirm a received message reached the client |
| `chat.seen` | Confirm a received message was displayed in the open conversation |
| `presence.subscribe` | Receive presence updates for selected users |
| `chat.ping` | Refresh presence heartbeat |

| Frontend receives | Purpose |
| --- | --- |
| `chat.connected` | Socket JWT was accepted |
| `chat.message` | A new message arrived |
| `chat.message.sent` | Sender's message was accepted by Kafka |
| `chat.message.delivered` / `chat.message.seen` | Receipt update for a sent message |
| `chat.typing` | Another member started/stopped typing |
| `presence.snapshot` / `presence.changed` | Current or changed online status |
| `chat.error` | Socket request was rejected |

## Project status

loopTalk is actively under development.

The current focus is building a reliable distributed messaging foundation. The project is being developed incrementally, with a focus on microservices architecture, realtime communication, message persistence, and reliable event processing.

The backend is still evolving, and several areas remain under development, including OAuth and advanced account security, social features, advanced messaging capabilities, the complete user-facing application, security hardening, testing, and production operations.

This is not yet a production-ready product. The long-term goal is to build a scalable social messaging platform for the South Asian market.

## Health and metrics

| Service | Liveness | Readiness | Metrics |
|---|---|---|---|
| Realtime gateway | `http://localhost:3001/health/live` | `http://localhost:3001/health/ready` | `http://localhost:3001/metrics` |
| Chat service | `http://localhost:3002/health/live` | `http://localhost:3002/health/ready` | `http://localhost:3002/metrics` |

## Useful Nx commands

```sh
# List projects
npm exec nx -- show projects

# Build all backend services
npm exec nx -- run-many -t build -p @org/api-gateway @org/user-service @org/chat-service @org/realtime-gateway

# Run tests
npm exec nx -- run-many -t test -p @org/api-gateway @org/user-service @org/chat-service @org/realtime-gateway

# Type-check and lint
npm exec nx -- run-many -t typecheck lint -p @org/api-gateway @org/user-service @org/chat-service @org/realtime-gateway
```

## Storage model

- PostgreSQL stores users and login-related user information.
- MongoDB stores conversations, chat messages, and message receipts.
- Redis stores Socket.IO coordination, temporary presence data, and cached
  conversation membership.
- Kafka stores durable chat-message and receipt events before database storage
  and realtime fanout.
- RabbitMQ carries request/response communication between NestJS services.

For Kubernetes deployment, production secrets, MongoDB indexes, metrics, and
load testing, see [deploy/README.md](deploy/README.md).
