# LoopTalk

## Distributed Real-Time Messaging App

LoopTalk is an Nx-based microservices starter built with NestJS, Kafka,
RabbitMQ, Redis, PostgreSQL, MongoDB, and Socket.IO. It supports scalable
realtime messaging, group conversations, presence, delivery receipts, and
asynchronous event processing.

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

## Product roadmap / remaining work

LoopTalk already has the core realtime chat foundation. The following features
are not part of the current starter and are sensible next steps.

### Identity and account security

- OAuth sign-in and account linking, such as Google, Apple, or GitHub
- Refresh tokens, secure logout from all devices, and token rotation
- Email verification, password reset, and change-password flows
- Optional multi-factor authentication
- Login/device history and suspicious-login alerts

### Messaging and conversation features

- Add/remove group members, group admin roles, ownership transfer, and group
  settings
- Edit, delete, forward, reply to, pin, and react to messages
- Message search, media gallery, shared files, and link previews
- Voice messages, audio/video calling, and screen sharing
- User blocking, reporting, moderation tools, and content policies
- User profiles, avatars, custom notification and privacy settings

### Notifications and user experience

- Mobile push notifications and browser notifications for offline users
- Email notifications where appropriate
- Notification preferences per user and per conversation
- A polished responsive frontend, accessibility work, dark mode, localisation,
  and offline/reconnect behaviour

### Production hardening

- REST API rate limits, abuse prevention, CAPTCHA where needed, and upload
  malware scanning
- Object storage and CDN-backed attachments instead of local disk storage
- Database backups, retention policies, disaster recovery, and data exports
- CI/CD, secret management, container registry, staging environments, and
  infrastructure-as-code
- Distributed tracing, dashboards, alerting, Kafka consumer-lag alerts, and
  regular capacity/load testing
- End-to-end browser tests, security tests, and a formal API/Socket.IO contract

OAuth is therefore not implemented yet; it belongs in the identity and account
security phase above.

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

## Health and metrics

| Service | Liveness | Readiness | Metrics |
| --- | --- | --- |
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
