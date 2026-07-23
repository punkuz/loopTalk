import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  OnGatewayDisconnect,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
  WsException,
} from '@nestjs/websockets';
import type { WsResponse } from '@nestjs/websockets';
import type { Namespace, Socket } from 'socket.io';
import { WsAuthService } from '../auth/ws-auth.service';
import { ConversationAccessService } from '../conversation/conversation-access.service';
import type {
  ChatMessageCreatedEvent,
  MessageAttachment,
} from '../kafka/chat-message.event';
import type { ChatReceiptUpdatedEvent } from '../kafka/chat-receipt.event';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { PresenceService } from '../presence/presence.service';
import { SocketRateLimiterService } from './socket-rate-limiter.service';
import { InfrastructureHealthService } from '../infrastructure-health.service';
import { RealtimeMetricsService } from '../metrics/realtime-metrics.service';

interface ConnectedResponse {
  connectionId: string;
  serverId: string;
  userId: number;
}

interface SendMessageCommand {
  clientMessageId: string;
  conversationId: string;
  content: string;
  attachments: MessageAttachment[];
}

interface ReceiptCommand {
  messageId: string;
  senderId: number;
  conversationId: string;
  receiptToken: string;
}

interface ChatMessageEvent {
  clientMessageId: string;
  conversationId: string;
  content: string;
  attachments: MessageAttachment[];
  messageId: string;
  senderId: number;
  sentAt: string;
  receiptToken: string;
}

interface MessageStatusEvent {
  messageId: string;
  senderId: number;
  conversationId: string;
  recipientId?: number;
  status: 'sent' | 'delivered' | 'seen';
  occurredAt: string;
}

@WebSocketGateway({ namespace: '/chat' })
export class ChatGateway implements OnGatewayConnection, OnGatewayDisconnect {
  @WebSocketServer()
  private readonly namespace!: Namespace;

  private readonly serverId: string;
  private readonly receiptSecret: string;
  private readonly logger = new Logger(ChatGateway.name);

  constructor(
    private readonly authService: WsAuthService,
    private readonly kafkaProducer: KafkaProducerService,
    private readonly conversationAccess: ConversationAccessService,
    private readonly presence: PresenceService,
    private readonly rateLimiter: SocketRateLimiterService,
    private readonly infrastructureHealth: InfrastructureHealthService,
    private readonly metrics: RealtimeMetricsService,
    config: ConfigService,
  ) {
    this.serverId =
      config.get<string>('INSTANCE_ID') ?? `realtime-${process.pid}`;
    this.receiptSecret =
      config.get<string>('MESSAGE_RECEIPT_SECRET') ??
      config.getOrThrow<string>('JWT_SECRET');
  }

  /**
   * Called automatically by Socket.IO when a frontend opens a connection to
   * the `/chat` namespace. The frontend does not emit an event for this.
   *
   * Scenario: a user opens the app, refreshes the page, or reconnects after a
   * network interruption. We authenticate the supplied JWT, put every one of
   * the user's browser tabs/devices in their personal `user:<id>` room, mark
   * this particular socket as online in Redis, and then send `chat.connected`.
   *
   * A user may have several sockets (for example, phone and browser). Redis
   * records each socket separately, so the user becomes offline only after
   * their final socket disconnects.
   */
  async handleConnection(client: Socket): Promise<void> {
    // The JWT arrives during the Socket.IO handshake, before any chat event.
    const token = this.extractToken(client);

    if (!token) {
      // A socket without a token must never receive chat or presence events.
      this.rejectConnection(client);
      return;
    }

    try {
      // Verify the JWT once, then keep its user information on this socket.
      const user = await this.authService.verifyToken(token);
      client.data.user = user;

      // Every device/tab for this user joins this personal delivery address.
      // `emitToUser(user.id, ...)` later reaches all of those sockets.
      await client.join(this.userRoom(user.id));
      this.metrics.connectionOpened();

      // Add this one socket ID to Redis presence. `becameOnline` is true only
      // when this is the user's first active socket across gateway instances.
      const becameOnline = await this.presence.connect(user.id, client.id);
      if (becameOnline) {
        // Notify clients that previously subscribed to watch this user.
        this.emitPresence(user.id, true);
      }

      // A reconnect can mean the user received messages while offline. Publish
      // their delivery receipts without delaying/denying the connection later.
      await this.deliverPendingMessages(user.id);

      // This is a server-to-frontend confirmation that the chat socket is ready.
      client.emit('chat.connected', {
        connectionId: client.id,
        serverId: this.serverId,
        userId: user.id,
      } satisfies ConnectedResponse);
    } catch {
      // Invalid/expired JWTs and verification failures are treated identically.
      this.rejectConnection(client);
    }
  }

  /**
   * Called automatically by Socket.IO when it detects that this socket has
   * closed. Typical scenarios are closing a tab, logging out, losing the
   * network, or a Socket.IO heartbeat timing out.
   *
   * This is not called by `socket.emit()` from the frontend. It removes only
   * this socket from Redis presence. If it was the user's last socket,
   * `presence.disconnect()` returns true and we notify every client watching
   * that user with `presence.changed` set to `online: false`.
   */
  async handleDisconnect(client: Socket): Promise<void> {
    // Rate-limit counters belong to this socket and are useless after it closes.
    this.rateLimiter.clear(client.id);
    const userId = client.data.user?.id as number | undefined;
    if (!Number.isInteger(userId) || !userId) {
      // The socket may have failed before authentication completed.
      return;
    }
    this.metrics.connectionClosed();

    // Remove only this socket. A user with another active device stays online.
    if (await this.presence.disconnect(userId, client.id)) {
      // The final active socket disappeared, so watchers should show Offline.
      this.emitPresence(userId, false);
    }
  }

  @SubscribeMessage('chat.ping')
  /**
   * Called when the connected frontend emits `chat.ping` (the test client does
   * this every 30 seconds). This is an application-level heartbeat: it means
   * “this browser socket is still alive.”
   *
   * `presence.touch()` refreshes this socket's expiry time in Redis. Without
   * future pings or a disconnect, the socket's presence record eventually
   * becomes stale. The returned `chat.pong` lets the frontend know the
   * gateway received its heartbeat.
   */
  async handlePing(
    @ConnectedSocket() client: Socket,
  ): Promise<WsResponse<ConnectedResponse>> {
    // Do not trust an ID supplied in the ping payload; use the authenticated
    // identity stored when this socket connected.
    const userId = this.authenticatedUserId(client);

    // Refresh this socket's Redis expiry so it remains counted as online.
    await this.presence.touch(userId, client.id);

    // Nest turns this return value into a `chat.pong` Socket.IO event.
    return {
      event: 'chat.pong',
      data: {
        connectionId: client.id,
        serverId: this.serverId,
        userId,
      },
    };
  }

  @SubscribeMessage('presence.subscribe')
  /**
   * Called when a frontend wants to display online/offline indicators for a
   * list of users. For example, User A opens a conversation or contact list
   * containing User B, so A emits:
   * `socket.emit('presence.subscribe', { userIds: [B] })`.
   *
   * We add A's socket to `presence:<userId>` rooms. Later, when that user's
   * connection or disconnection changes their presence, `emitPresence()` can
   * send an update only to interested clients. We also call
   * `presence.statuses()` immediately and send `presence.snapshot`, so A does
   * not have to wait for B's next change to know B's current status.
   */
  async handlePresenceSubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    // Ensure only an authenticated user can subscribe to presence updates.
    this.authenticatedUserId(client);
    const userIds = this.parsePresenceUserIds(rawCommand);

    // Joining `presence:B` means this socket wants future changes for B only.
    // It does not put the current user into B's personal `user:B` room.
    await Promise.all(
      userIds.map((userId) => client.join(this.presenceRoom(userId))),
    );

    // Send the requester an immediate answer for their sidebar. Future changes
    // are sent separately as `presence.changed` by `emitPresence()`.
    client.emit('presence.snapshot', {
      statuses: await this.presence.statuses(userIds),
    });
  }

  @SubscribeMessage('chat.send')
  /**
   * Called when the sender's frontend emits `chat.send` after the user presses
   * Send. It validates the payload, applies a per-socket rate limit, and
   * confirms that the sender belongs to the conversation.
   *
   * This method does not directly emit the message to recipients. It publishes
   * a `chat.message.created` event to Kafka. Kafka later invokes
   * `fanoutChatMessage()` through the fanout consumer, which is the point at
   * which the sender and recipients receive Socket.IO events.
   */
  async handleSendMessage(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    // The sender ID always comes from the verified socket, never from the
    // frontend payload, so a client cannot pretend to be another user.
    const senderId = this.authenticatedUserId(client);

    // Reject bursts before doing cache/RabbitMQ/Kafka work.
    this.enforceRateLimit(client, 'message');

    // Validate text, conversation ID, attachment shape, and size limits.
    const command = this.parseSendMessage(rawCommand);

    // The conversation ID came from the frontend, so confirm the sender is a
    // real member before accepting a message for that conversation.
    if (!(await this.conversationAccess.isMember(command.conversationId, senderId))) {
      throw new WsException({
        code: 'CONVERSATION_FORBIDDEN',
        message: 'You are not a member of this conversation',
      });
    }
    // The frontend may retry the same `clientMessageId`; this makes the server
    // message ID stable for that retry instead of creating a different message.
    const messageId = this.messageId(senderId, command.clientMessageId);

    try {
      // Kafka is the hand-off point. Live fanout and MongoDB storage consume
      // this same event independently after this method completes.
      await this.kafkaProducer.publishChatMessage({
        eventName: 'chat.message.created',
        eventVersion: 1,
        messageId,
        clientMessageId: command.clientMessageId,
        conversationId: command.conversationId,
        senderId,
        content: command.content,
        attachments: command.attachments,
        createdAt: new Date().toISOString(),
      } satisfies ChatMessageCreatedEvent);
      // Record acceptance only after Kafka acknowledges the producer request.
      this.metrics.accepted('message');
    } catch {
      // The frontend receives this WebSocket error rather than a false success.
      this.metrics.rejected('message');
      throw new WsException({
        code: 'MESSAGE_NOT_SENT',
        message: 'The message could not be accepted',
      });
    }
  }

  /**
   * Called by `KafkaFanoutConsumer`, not by the frontend. It runs after Kafka
   * delivers a message event that was accepted by `handleSendMessage()`.
   *
   * Scenario: User A sent a message. This method tells A that it is `sent`,
   * then looks up the conversation members and emits `chat.message` to every
   * recipient's personal room. Personal rooms deliver the message to all of a
   * user's connected devices.
   */
  async fanoutChatMessage(event: ChatMessageCreatedEvent): Promise<void> {
    this.metrics.fanout('message');

    // The receipt token lets a recipient later prove that this gateway issued
    // the message before it accepts `delivered` or `seen` from that recipient.
    const receiptToken = this.createReceiptToken(
      event.messageId,
      event.senderId,
      event.conversationId,
    );
    // This is the server-to-frontend payload. `conversationId` tells the
    // recipient UI where to display it; the personal room only selects devices.
    const message: ChatMessageEvent = {
      clientMessageId: event.clientMessageId,
      content: event.content,
      attachments: event.attachments ?? [],
      messageId: event.messageId,
      conversationId: event.conversationId,
      senderId: event.senderId,
      sentAt: event.createdAt,
      receiptToken,
    };

    // A's UI initially shows an optimistic “sending” message. This event moves
    // that exact message to “sent” using messageId/clientMessageId information.
    this.emitToUser(event.senderId, 'chat.message.sent', {
      messageId: event.messageId,
      senderId: event.senderId,
      conversationId: event.conversationId,
      status: 'sent',
      occurredAt: event.createdAt,
    } satisfies MessageStatusEvent);

    // Obtain the authoritative member list; do not trust any recipient list
    // supplied by A when they originally emitted `chat.send`.
    const recipientIds = (
      await this.conversationAccess.getMembers(event.conversationId)
    ).filter((memberId) => memberId !== event.senderId);
    for (const recipientId of recipientIds) {
      // A personal room reaches the recipient's active tabs/devices even when
      // that recipient is viewing another conversation. Offline rooms are empty.
      this.emitToUser(recipientId, 'chat.message', message);
    }
  }

  /**
   * Called by `KafkaFanoutConsumer`, not by the frontend. It runs when Kafka
   * delivers a receipt event created after a recipient marks a message as
   * delivered or seen.
   *
   * The event is sent back to the original sender, so their UI can update the
   * message status (for example, from `sent` to `seen`).
   */
  fanoutReceipt(event: ChatReceiptUpdatedEvent): void {
    this.metrics.fanout('receipt');
    // Only the original sender needs this status update in their message UI.
    this.emitToUser(event.senderId, `chat.message.${event.status}`, {
      messageId: event.messageId,
      senderId: event.senderId,
      conversationId: event.conversationId,
      recipientId: event.userId,
      status: event.status,
      occurredAt: event.occurredAt,
    } satisfies MessageStatusEvent);
  }

  @SubscribeMessage('chat.join')
  /**
   * Called when a frontend emits `chat.join` for a conversation it is about to
   * actively use. After verifying membership, this socket joins the temporary
   * `conversation:<id>` Socket.IO room.
   *
   * That room is used for live conversation-wide events such as typing. The
   * user also remains in their personal `user:<id>` room for message delivery.
   */
  async handleJoin(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    const userId = this.authenticatedUserId(client);
    const conversationId = this.parseConversationId(rawCommand);

    // Prevent a client from joining a room for a conversation it does not own.
    if (!(await this.conversationAccess.isMember(conversationId, userId))) {
      throw new WsException({
        code: 'CONVERSATION_FORBIDDEN',
        message: 'You are not a member of this conversation',
      });
    }

    // This room is for ephemeral conversation broadcasts (currently typing),
    // not for durable message delivery.
    await client.join(this.conversationRoom(conversationId));
    // Lets the frontend know its `chat.join` request was accepted.
    client.emit('chat.joined', { conversationId });
  }

  @SubscribeMessage('chat.typing')
  /**
   * Called while the frontend detects that the user has started or stopped
   * typing in an open conversation. It checks the user's membership and sends
   * the typing update to the other sockets in that conversation room.
   *
   * The event is `volatile`: it is intentionally allowed to be dropped during
   * a brief network problem because a typing indicator is temporary and should
   * never be queued like a chat message.
   */
  async handleTyping(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    const userId = this.authenticatedUserId(client);
    this.enforceRateLimit(client, 'typing');

    // Require an explicit boolean rather than accepting arbitrary client data.
    if (!this.isRecord(rawCommand) || typeof rawCommand.isTyping !== 'boolean') {
      throw this.invalidPayload('isTyping must be a boolean');
    }
    const conversationId = this.parseConversationId(rawCommand);
    // A user must not be able to make typing indicators appear in other chats.
    if (!(await this.conversationAccess.isMember(conversationId, userId))) {
      throw new WsException({
        code: 'CONVERSATION_FORBIDDEN',
        message: 'You are not a member of this conversation',
      });
    }

    // `client.to(...)` intentionally excludes the typing user's own socket.
    // `volatile` avoids queueing an outdated “is typing” event.
    client.to(this.conversationRoom(conversationId)).volatile.emit(
      'chat.typing',
      {
        conversationId,
        userId,
        isTyping: rawCommand.isTyping,
        occurredAt: new Date().toISOString(),
      },
    );
  }

  @SubscribeMessage('chat.open')
  /**
   * Called when the frontend emits `chat.open` after the user opens a specific
   * conversation. We remember the open conversation on this socket only.
   *
   * The stored value is later used by `handleSeen`: a client may mark messages
   * as seen only for the conversation currently visible to that client.
   */
  async handleOpenConversation(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    const userId = this.authenticatedUserId(client);
    const conversationId = this.parseConversationId(rawCommand);
    // Verify membership before recording which screen this socket claims to see.
    if (!(await this.conversationAccess.isMember(conversationId, userId))) {
      throw new WsException({
        code: 'CONVERSATION_FORBIDDEN',
        message: 'You are not a member of this conversation',
      });
    }

    // Socket-local state: another tab/device can be viewing a different chat.
    client.data.openConversationId = conversationId;
    // The frontend waits for this before sending `chat.seen` receipts.
    client.emit('chat.opened', { conversationId });
  }

  @SubscribeMessage('chat.close')
  /**
   * Called when the frontend emits `chat.close` after the user leaves a
   * conversation. It removes the socket-local open-conversation marker set by
   * `handleOpenConversation()`.
   *
   * This does not disconnect the user and does not remove them from their
   * conversation room; it prevents future `chat.seen` events for this
   * conversation until it is opened again.
   */
  handleCloseConversation(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): void {
    this.authenticatedUserId(client);
    const conversationId = this.parseConversationId(rawCommand);
    if (client.data.openConversationId === conversationId) {
      // Only clear it when this close event matches the currently open chat.
      delete client.data.openConversationId;
    }
    // Tell the frontend that its local viewing state is no longer active.
    client.emit('chat.closed', { conversationId });
  }

  @SubscribeMessage('chat.delivered')
  /**
   * Called when a recipient frontend has received a message and emits
   * `chat.delivered`. The shared receipt logic validates and publishes a
   * `delivered` receipt to Kafka; Kafka then calls `fanoutReceipt()` to update
   * the original sender.
   */
  async handleDelivered(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    await this.forwardReceipt(client, rawCommand, 'delivered');
  }

  @SubscribeMessage('chat.seen')
  /**
   * Called when a recipient frontend displays a message in its currently open
   * conversation and emits `chat.seen`. It follows the receipt flow above,
   * but also requires that `chat.open` was previously sent for that
   * conversation.
   */
  async handleSeen(
    @ConnectedSocket() client: Socket,
    @MessageBody() rawCommand: unknown,
  ): Promise<void> {
    await this.forwardReceipt(client, rawCommand, 'seen');
  }

  /**
   * Internal helper called by gateway code and Kafka fanout methods. It sends
   * a server-to-client event to every connected socket owned by one user.
   * Frontends listen with `socket.on(event, handler)`; they do not call this
   * method themselves.
   */
  emitToUser(userId: number, event: string, payload: unknown): void {
    // Socket.IO resolves the room to zero, one, or many sockets for this user.
    this.namespace.to(this.userRoom(userId)).emit(event, payload);
  }

  /**
   * Internal helper for a server-to-client event aimed at sockets that joined
   * one conversation room. `exceptUserId` is used when the initiating user
   * should not receive their own broadcast.
   */
  emitToConversation(
    conversationId: string,
    event: string,
    payload: unknown,
    exceptUserId?: number,
  ): void {
    const target = this.namespace.to(this.conversationRoom(conversationId));
    // `except()` is useful when the initiating user's other sockets should not
    // receive the same conversation broadcast.
    (exceptUserId ? target.except(this.userRoom(exceptUserId)) : target).emit(
      event,
      payload,
    );
  }

  /**
   * Shared implementation behind `chat.delivered` and `chat.seen`.
   *
   * It is called only by those two frontend-triggered handlers. It validates
   * that the recipient belongs to the conversation, cannot acknowledge their
   * own message, and holds the receipt token issued with the message. A valid
   * receipt is published to Kafka instead of being sent directly to the
   * original sender.
   */
  private async forwardReceipt(
    client: Socket,
    rawCommand: unknown,
    status: 'delivered' | 'seen',
  ): Promise<void> {
    // The recipient is the user connected on this socket, not `senderId` from
    // the incoming payload.
    const recipientId = this.authenticatedUserId(client);
    this.enforceRateLimit(client, 'receipt');
    const command = this.parseReceipt(rawCommand);

    // “Seen” is meaningful only when this exact chat is open in this tab.
    if (
      status === 'seen' &&
      client.data.openConversationId !== command.conversationId
    ) {
      throw new WsException({
        code: 'CONVERSATION_NOT_OPEN',
        message: 'A message can only be seen from the open conversation',
      });
    }

    // The message author cannot report that they delivered/seen their own text.
    if (recipientId === command.senderId) {
      throw new WsException({
        code: 'INVALID_RECEIPT',
        message: 'A sender cannot acknowledge their own message',
      });
    }

    // The recipient must also belong to the stated conversation.
    if (
      !(await this.conversationAccess.isMember(
        command.conversationId,
        recipientId,
      ))
    ) {
      throw new WsException({
        code: 'CONVERSATION_FORBIDDEN',
        message: 'You are not a member of this conversation',
      });
    }

    // Reject fabricated receipt events: the token was generated during fanout.
    if (
      !this.isValidReceiptToken(
        command.receiptToken,
        command.messageId,
        command.senderId,
        command.conversationId,
      )
    ) {
      throw new WsException({
        code: 'INVALID_RECEIPT',
        message: 'The message receipt is invalid',
      });
    }

    try {
      // Kafka receipt fanout later sends the updated status back to the sender.
      await this.kafkaProducer.publishChatReceipt({
        eventName: 'chat.receipt.updated',
        eventVersion: 1,
        messageId: command.messageId,
        senderId: command.senderId,
        conversationId: command.conversationId,
        userId: recipientId,
        status,
        occurredAt: new Date().toISOString(),
      });
      this.metrics.accepted('receipt');
    } catch {
      // Never tell a client a receipt was accepted if Kafka could not take it.
      this.metrics.rejected('receipt');
      throw new WsException({
        code: 'RECEIPT_NOT_ACCEPTED',
        message: 'The message receipt could not be accepted',
      });
    }
  }

  /**
   * Called internally during `handleConnection()` after a user successfully
   * reconnects. It asks the Chat Service for messages that reached this user
   * while they were offline, then publishes `delivered` receipts for them.
   *
   * Failure here is logged but does not reject the socket connection: the user
   * should still be able to use chat even if this follow-up action fails.
   */
  private async deliverPendingMessages(userId: number): Promise<void> {
    try {
      // Chat Service finds messages received while this user had no live socket.
      const messages = await this.conversationAccess.pendingDeliveries(userId);
      const occurredAt = new Date().toISOString();
      // Batch-publish delivery receipts so original senders can see “delivered”.
      await this.kafkaProducer.publishChatReceipts(
        messages.map((message) => ({
          eventName: 'chat.receipt.updated',
          eventVersion: 1,
          messageId: message.messageId,
          senderId: message.senderId,
          conversationId: message.conversationId,
          userId,
          status: 'delivered',
          occurredAt,
        })),
      );
      // Count one accepted receipt for each pending message included in the batch.
      messages.forEach(() => this.metrics.accepted('receipt'));
    } catch (error) {
      // Presence/chat connection remains usable even if pending receipt sync fails.
      this.logger.warn(
        `Could not publish pending deliveries for user ${userId}: ${
          error instanceof Error ? error.message : 'unknown error'
        }`,
      );
    }
  }

  /**
   * Internal authorization guard used by every client-triggered handler.
   * `handleConnection()` saved the verified JWT payload in `client.data.user`;
   * this method retrieves its user ID and rejects calls from unauthenticated
   * sockets.
   */
  private authenticatedUserId(client: Socket): number {
    const userId = client.data.user?.id as number | undefined;

    if (!Number.isInteger(userId) || (userId ?? 0) < 1) {
      // A handler should never continue without a verified socket identity.
      throw new WsException('Unauthorized');
    }

    return userId as number;
  }

  /** Validates the payload supplied with frontend `chat.send` events. */
  private parseSendMessage(rawCommand: unknown): SendMessageCommand {
    if (!this.isRecord(rawCommand)) {
      throw this.invalidPayload('Message payload must be an object');
    }

    // Destructure only after confirming the value is an object.
    const { clientMessageId, conversationId, content, attachments } = rawCommand;

    if (
      typeof clientMessageId !== 'string' ||
      clientMessageId.length < 1 ||
      clientMessageId.length > 128
    ) {
      throw this.invalidPayload('clientMessageId must be 1-128 characters');
    }

    if (
      typeof conversationId !== 'string' ||
      conversationId.length < 1 ||
      conversationId.length > 128
    ) {
      throw this.invalidPayload('conversationId must be 1-128 characters');
    }

    if (typeof content !== 'string' || content.length > 4_000) {
      throw this.invalidPayload('content must be at most 4000 characters');
    }

    // Attachment URLs must already come from the approved upload endpoints.
    const parsedAttachments = this.parseAttachments(attachments);
    if (content.trim().length === 0 && parsedAttachments.length === 0) {
      throw this.invalidPayload('A message needs text or an attachment');
    }

    return {
      clientMessageId,
      conversationId,
      content,
      attachments: parsedAttachments,
    };
  }

  /** Validates optional attachments supplied within a frontend `chat.send`. */
  private parseAttachments(value: unknown): MessageAttachment[] {
    // Attachments are optional; a text-only message has no attachments field.
    if (value === undefined) return [];
    if (!Array.isArray(value) || value.length > 5) {
      throw this.invalidPayload('attachments must contain at most 5 items');
    }

    return value.map((attachment) => {
      if (!this.isRecord(attachment)) {
        throw this.invalidPayload('attachment is invalid');
      }
      const { kind, url, name, mimeType, size } = attachment;
      // Validate file metadata and allow only this application's own upload URLs.
      if (
        (kind !== 'photo' && kind !== 'file') ||
        typeof url !== 'string' ||
        !/^\/api\/v1\/chat\/uploads\/(photos|files)\/[a-f0-9-]{36}(?:\.[a-z0-9]{1,10})?$/.test(
          url,
        ) ||
        (kind === 'photo' && !url.includes('/photos/')) ||
        (kind === 'file' && !url.includes('/files/')) ||
        typeof name !== 'string' ||
        name.length < 1 ||
        name.length > 255 ||
        typeof mimeType !== 'string' ||
        mimeType.length < 1 ||
        mimeType.length > 150 ||
        !Number.isInteger(size) ||
        (size as number) < 1 ||
        (size as number) > 20 * 1024 * 1024
      ) {
        throw this.invalidPayload('attachment is invalid');
      }
      return { kind, url, name, mimeType, size } as MessageAttachment;
    });
  }

  /** Validates the payload supplied with frontend receipt events. */
  private parseReceipt(rawCommand: unknown): ReceiptCommand {
    if (!this.isRecord(rawCommand)) {
      throw this.invalidPayload('Receipt payload must be an object');
    }

    // The frontend returns these values from the message it received.
    const { messageId, senderId, conversationId, receiptToken } = rawCommand;

    if (typeof messageId !== 'string' || !/^[a-f0-9]{64}$/.test(messageId)) {
      throw this.invalidPayload('messageId is invalid');
    }

    if (!Number.isInteger(senderId) || (senderId as number) < 1) {
      throw this.invalidPayload('senderId must be a positive integer');
    }

    if (
      typeof conversationId !== 'string' ||
      conversationId.length < 1 ||
      conversationId.length > 128
    ) {
      throw this.invalidPayload('conversationId is invalid');
    }

    if (
      typeof receiptToken !== 'string' ||
      !/^[a-f0-9]{64}$/.test(receiptToken)
    ) {
      throw this.invalidPayload('receiptToken is invalid');
    }

    return {
      messageId,
      senderId: senderId as number,
      conversationId,
      receiptToken,
    };
  }

  /**
   * Makes a deterministic message ID from the sender and frontend-generated
   * client message ID. Retrying the same client request produces the same ID.
   */
  private messageId(senderId: number, clientMessageId: string): string {
    return createHash('sha256')
      .update(`${senderId}:${clientMessageId}`)
      .digest('hex');
  }

  /**
   * Creates the server-signed token attached to a delivered message. A
   * recipient must return this token when reporting delivery or seen status.
   */
  private createReceiptToken(
    messageId: string,
    senderId: number,
    conversationId: string,
  ): string {
    return createHmac('sha256', this.receiptSecret)
      .update(`${messageId}:${senderId}:${conversationId}`)
      .digest('hex');
  }

  /**
   * Checks that a receipt token was created by this gateway for this exact
   * message, sender, and conversation before accepting a status update.
   */
  private isValidReceiptToken(
    actualToken: string,
    messageId: string,
    senderId: number,
    conversationId: string,
  ): boolean {
    // Recreate what the token should be using the gateway's private secret.
    const expectedToken = this.createReceiptToken(
      messageId,
      senderId,
      conversationId,
    );

    // Constant-time comparison avoids leaking token information via timing.
    return timingSafeEqual(
      Buffer.from(actualToken, 'hex'),
      Buffer.from(expectedToken, 'hex'),
    );
  }

  /** Small validation helper: true only for a non-null, non-array object. */
  private isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
  }

  /** Creates a consistent WebSocket error for malformed frontend input. */
  private invalidPayload(message: string): WsException {
    return new WsException({ code: 'INVALID_PAYLOAD', message });
  }

  /**
   * Protects this gateway from one socket sending too many message, receipt,
   * or typing events in a short period. Called before processing those events.
   */
  private enforceRateLimit(
    client: Socket,
    bucket: 'message' | 'receipt' | 'typing',
  ): void {
    if (!this.rateLimiter.consume(client.id, bucket)) {
      // The frontend receives a WebSocket error and should slow/retry later.
      throw new WsException({
        code: 'RATE_LIMITED',
        message: `Too many ${bucket} events`,
      });
    }
  }

  /** Extracts and validates a conversation ID from a frontend event payload. */
  private parseConversationId(rawCommand: unknown): string {
    if (!this.isRecord(rawCommand)) {
      throw this.invalidPayload('Payload must be an object');
    }
    const { conversationId } = rawCommand;
    if (
      typeof conversationId !== 'string' ||
      conversationId.length < 1 ||
      conversationId.length > 128
    ) {
      throw this.invalidPayload('conversationId is invalid');
    }
    return conversationId;
  }

  /**
   * Extracts the user IDs requested by frontend `presence.subscribe`, removes
   * duplicates, and limits each request to 100 valid user IDs.
   */
  private parsePresenceUserIds(rawCommand: unknown): number[] {
    if (!this.isRecord(rawCommand) || !Array.isArray(rawCommand.userIds)) {
      throw this.invalidPayload('userIds must be an array');
    }
    // A Set prevents one frontend request from subscribing to the same user twice.
    const userIds = [...new Set(rawCommand.userIds)];
    if (
      userIds.length > 100 ||
      userIds.some((userId) => !Number.isInteger(userId) || userId < 1)
    ) {
      throw this.invalidPayload('userIds must contain up to 100 valid IDs');
    }
    return userIds;
  }

  /**
   * Internal server-to-client notification for a presence transition. It is
   * called when `handleConnection()` makes a user online for the first time or
   * when `handleDisconnect()` removes their final socket.
   *
   * Only sockets that previously called `presence.subscribe` for this user are
   * in `presence:<userId>` and receive `presence.changed`.
   */
  private emitPresence(userId: number, online: boolean): void {
    if (!this.infrastructureHealth.isRedisReady()) {
      // Do not claim a reliable presence change if Redis is unavailable.
      return;
    }
    // This reaches only watcher sockets that previously joined `presence:<id>`.
    this.namespace.to(this.presenceRoom(userId)).emit('presence.changed', {
      userId,
      online,
      occurredAt: new Date().toISOString(),
    });
  }

  /**
   * Reads the JWT supplied by the frontend during the Socket.IO handshake.
   * The frontend may provide it as `auth.token` or an Authorization header.
   */
  private extractToken(client: Socket): string | null {
    // Support both common Socket.IO authentication styles used by clients.
    const authToken = client.handshake.auth?.token;
    const authorization = client.handshake.headers.authorization;
    const rawToken =
      typeof authToken === 'string'
        ? authToken
        : typeof authorization === 'string'
          ? authorization
          : null;

    if (!rawToken) {
      return null;
    }

    // Normalize `Bearer <jwt>` and plain JWT values to the token verifier input.
    return rawToken.startsWith('Bearer ')
      ? rawToken.slice('Bearer '.length)
      : rawToken;
  }

  /** Sends an authorization error and immediately closes an invalid socket. */
  private rejectConnection(client: Socket): void {
    client.emit('chat.error', { code: 'UNAUTHORIZED' });
    client.disconnect(true);
  }

  /** Room containing every currently connected socket for one user. */
  private userRoom(userId: number): string {
    return `user:${userId}`;
  }

  /** Room containing sockets that explicitly joined one active conversation. */
  private conversationRoom(conversationId: string): string {
    return `conversation:${conversationId}`;
  }

  /** Room containing clients that subscribed to watch one user's presence. */
  private presenceRoom(userId: number): string {
    return `presence:${userId}`;
  }
}
