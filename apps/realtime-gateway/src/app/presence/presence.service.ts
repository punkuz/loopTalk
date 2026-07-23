import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import {
  createClient,
  createCluster,
  RedisClientType,
  RedisClusterType,
} from 'redis';

type RedisConnection = RedisClientType | RedisClusterType;

/**
 * Stores the online/offline state shared by every realtime-gateway instance.
 *
 * Redis layout for User 42:
 *
 *   key: `chat:presence:42:connections`
 *   type: Redis sorted set (ZSET)
 *   member: a Socket.IO socket ID (one per browser tab/device)
 *   score: the time at which that socket's presence should be treated as stale
 *
 * We track sockets rather than only a true/false flag because one user can be
 * connected from several devices. The user is online while at least one
 * non-expired socket ID remains in their sorted set.
 */
@Injectable()
export class PresenceService implements OnModuleInit, OnApplicationShutdown {
  private readonly client: RedisConnection;
  private readonly ttlMilliseconds: number;

  constructor(config: ConfigService) {
    // Use Redis Cluster when cluster node URLs are configured; otherwise use
    // one local/standalone Redis server. The rest of this service uses the
    // same commands in both cases.
    const clusterNodes = config
      .get<string>('REDIS_CLUSTER_NODES')
      ?.split(',')
      .map((node) => node.trim())
      .filter(Boolean);

    this.client = clusterNodes?.length
      ? createCluster({ rootNodes: clusterNodes.map((url) => ({ url })) })
      : createClient({
          url: config.get<string>('REDIS_URL') ?? 'redis://localhost:6379',
        });
    // A socket is considered stale if it has not been connected, touched by a
    // `chat.ping`, or explicitly disconnected within this interval.
    this.ttlMilliseconds =
      Number(config.get<string>('PRESENCE_TTL_SECONDS') ?? 90) * 1_000;
  }

  /**
   * Nest calls this once while the realtime gateway is starting. Presence
   * methods need this connection because they read/write Redis for every
   * connecting socket, heartbeat, and status lookup.
   */
  async onModuleInit(): Promise<void> {
    await this.client.connect();
  }

  /**
   * Called by `ChatGateway.handleConnection()` after Socket.IO accepts and
   * authenticates a frontend connection.
   *
   * Scenario: User B opens the app in a browser. We add B's socket ID to B's
   * Redis ZSET with an expiry timestamp as its score. Before doing so, we
   * remove old socket entries and check whether another valid socket already
   * exists.
   *
   * Returns `true` only when B was previously offline. The gateway uses that
   * result to decide whether to broadcast `presence.changed { online: true }`.
   * Opening a second tab adds a second socket but returns `false`, preventing
   * an unnecessary second “B is online” notification.
   */
  async connect(userId: number, socketId: string): Promise<boolean> {
    const key = this.key(userId);
    await this.removeExpired(key);
    const wasOnline = (await this.client.zCard(key)) > 0;
    await this.client.zAdd(key, {
      score: Date.now() + this.ttlMilliseconds,
      value: socketId,
    });
    // This Redis-key TTL is a safety net. It removes the entire ZSET if no
    // method has refreshed it for twice the per-socket presence interval.
    await this.client.expire(key, Math.ceil((this.ttlMilliseconds * 2) / 1000));
    return !wasOnline;
  }

  /**
   * Called by `ChatGateway.handlePing()` whenever a connected frontend emits
   * `chat.ping` (the current test frontend does this every 30 seconds).
   *
   * “Touch” means refresh, not create a new connection: the same socket ID is
   * written again with a new future score. This tells Redis that this browser
   * is still alive and extends the safety-net TTL on the whole user key.
   */
  async touch(userId: number, socketId: string): Promise<void> {
    const key = this.key(userId);
    await this.client.zAdd(key, {
      score: Date.now() + this.ttlMilliseconds,
      value: socketId,
    });
    await this.client.expire(key, Math.ceil((this.ttlMilliseconds * 2) / 1000));
  }

  /**
   * Called by `ChatGateway.handleDisconnect()` when Socket.IO detects that one
   * browser tab/device has disconnected.
   *
   * It removes only the disconnected socket ID, then returns `true` if there
   * are no valid sockets left. The gateway uses `true` to broadcast
   * `presence.changed { online: false }` to clients watching this user.
   *
   * Example: closing one of B's two tabs returns `false`; closing B's final
   * tab returns `true`.
   */
  async disconnect(userId: number, socketId: string): Promise<boolean> {
    const key = this.key(userId);
    await this.client.zRem(key, socketId);
    await this.removeExpired(key);
    return (await this.client.zCard(key)) === 0;
  }

  /**
   * Called by `ChatGateway.handlePresenceSubscribe()` after a frontend asks
   * for the current status of users shown in its sidebar/contact list.
   *
   * It removes stale socket entries first, then returns an object such as
   * `{ 12: true, 34: false }`. The gateway sends that object to the requesting
   * frontend as `presence.snapshot`.
   *
   * This is a lookup only: it does not broadcast `presence.changed`. That
   * broadcast happens in the explicit connect/disconnect flow above.
   */
  async statuses(userIds: number[]): Promise<Record<number, boolean>> {
    const pairs = await Promise.all(
      userIds.map(async (userId) => {
        const key = this.key(userId);
        await this.removeExpired(key);
        return [userId, (await this.client.zCard(key)) > 0] as const;
      }),
    );
    return Object.fromEntries(pairs);
  }

  /**
   * Nest calls this during a graceful application shutdown. Closing the Redis
   * client releases this gateway instance's network connection; it does not
   * delete users' presence records.
   */
  async onApplicationShutdown(): Promise<void> {
    if (this.client.isOpen) {
      await this.client.close();
    }
  }

  /**
   * Removes ZSET members whose score is now in the past. Redis does not remove
   * individual sorted-set members automatically when their score/time passes;
   * this service performs that cleanup when `connect`, `disconnect`, or
   * `statuses` calls it.
   */
  private removeExpired(key: string): Promise<number> {
    return this.client.zRemRangeByScore(key, 0, Date.now());
  }

  /** Builds the Redis key that holds all active socket IDs for one user. */
  private key(userId: number): string {
    return `chat:presence:${userId}:connections`;
  }
}
