import { INestApplicationContext, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter, createShardedAdapter } from '@socket.io/redis-adapter';
import {
  createClient,
  createCluster,
  RedisClientType,
  RedisClusterType,
} from 'redis';
import { Server, ServerOptions } from 'socket.io';
import { InfrastructureHealthService } from '../infrastructure-health.service';

/**
 * RedisConnection: Can be either a single Redis instance or a Redis cluster
 * Think of it like: "I need a database connection, either one server or many"
 */
type RedisConnection = RedisClientType | RedisClusterType;

/**
 * SocketIoRedisAdapter: The adapter that connects Socket.IO to Redis
 * This is what allows multiple servers to share WebSocket connections
 */
type SocketIoRedisAdapter =
  ReturnType<typeof createAdapter> | ReturnType<typeof createShardedAdapter>;

/**
 * RedisIoAdapter: A custom Socket.IO adapter that uses Redis
 *
 * WHAT IT DOES:
 * - Allows multiple servers to share WebSocket connections
 * - Stores socket data in Redis so any server can reach any client
 * - Handles both single Redis and Redis cluster setups
 * - Adds health monitoring to check if Redis is working
 *
 * ANALOGY: Imagine a call center with many agents (servers).
 * Redis is the shared customer database that all agents can access.
 * This adapter makes sure all agents use the same database.
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly logger = new Logger(RedisIoAdapter.name);
  // The Redis adapter instance (the bridge between Socket.IO and Redis)
  private adapterConstructor?: SocketIoRedisAdapter;
  private pubClient?: RedisConnection;
  private subClient?: RedisConnection;

  /**
   * Constructor - Sets up the adapter
   *
   * @param app - The NestJS application (like the "brain" of your app)
   * @param config - For reading environment variables
   * @param health - For monitoring if Redis is working
   *
   * WHY super(app)? - The parent class (IoAdapter) needs the app to work
   * Think of it like: "Hey parent, here's the app you need!"
   */
  constructor(
    app: INestApplicationContext,
    private readonly config: ConfigService,
    private readonly health: InfrastructureHealthService,
  ) {
    super(app);
  }

  /**
   * Connect to Redis - This is the first thing you call
   *
   * WHAT IT DOES:
   * 1. Checks if we should use Redis cluster or single Redis
   * 2. Creates the appropriate Redis clients
   * 3. Sets up error handlers
   * 4. Connects to Redis
   * 5. Updates health status
   *
   * ANALOGY: This is like "plugging in" your Redis database.
   * You do this once when your app starts.
   */
  async connectToRedis(): Promise<void> {
    try {
      // STEP 1: Get Redis configuration
      const clusterNodes = this.getClusterNodes();
      // STEP 2: Setup the right type of Redis connection
      if (clusterNodes.length > 0) {
        // Use Redis cluster (multiple servers working together)
        await this.setupClusterAdapter(clusterNodes);
      } else {
        // Use single Redis server
        await this.setupSingleAdapter();
      }
      // STEP 3: Actually connect to Redis
      await this.initializeClients();
      this.health.setRedisReady(true);
      this.logger.log('Socket.IO Redis adapter connected');
    } catch (error) {
      // If anything fails, log the error and update health status
      this.logger.error(
        `Failed to connect to Redis: ${error instanceof Error ? error.message : String(error)}`,
      );
      this.health.setRedisReady(false);
      throw error; // Re-throw so the app knows something went wrong
    }
  }

  private async initializeClients(): Promise<void> {
    // Make sure clients exist
    if (!this.pubClient || !this.subClient) {
      throw new Error('Redis clients not initialized');
    }

    // Set up error handlers (what to do if something goes wrong)
    this.pubClient.on('error', (error: Error) => {
      this.health.setRedisReady(false);
      this.logger.error(`Redis publisher error: ${error.message}`);
    });
    this.subClient.on('error', (error: Error) => {
      this.health.setRedisReady(false);
      this.logger.error(`Redis subscriber error: ${error.message}`);
    });

    // Actually connect to Redis (this is where the "magic" happens)
    await Promise.all([this.pubClient.connect(), this.subClient.connect()]);
  }

  private async setupSingleAdapter(): Promise<void> {
    this.logger.log('Setting up single Redis instance');

    // Get Redis URL from environment or use default
    const redisUrl =
      this.config.get<string>('REDIS_URL') ?? 'redis://localhost:6379';

    // Create the Redis client
    this.pubClient = createClient({ url: redisUrl });

    // Create a duplicate client for subscribing
    this.subClient = this.pubClient.duplicate();

    // Create the standard Redis adapter
    this.adapterConstructor = createAdapter(this.pubClient, this.subClient, {
      key: 'social-backend:socket.io',
      publishOnSpecificResponseChannel: true, // Optimize message delivery
    });
  }

  private getClusterNodes(): string[] {
    const nodes = this.config.get<string>('REDIS_CLUSTER_NODES');
    return (
      nodes
        ?.split(',')
        .map((node) => node.trim())
        .filter(Boolean) ?? [] // Remove empty strings
    ); // If no nodes, return empty array
  }

  private async setupClusterAdapter(nodes: string[]): Promise<void> {
    this.logger.log(`Setting up Redis cluster with ${nodes.length} nodes`);

    // Create the main Redis cluster client
    this.pubClient = createCluster({
      rootNodes: nodes.map((url) => ({ url })), // List of all Redis nodes
    });

    // Create a duplicate client for subscribing (separate connection)
    this.subClient = this.pubClient.duplicate();

    // Create the adapter that knows how to work with Redis cluster
    this.adapterConstructor = createShardedAdapter(
      this.pubClient,
      this.subClient,
      {
        channelPrefix: 'social-backend:socket.io',
        subscriptionMode: 'dynamic', // Only subscribe to rooms when needed
      },
    );
  }

  override createIOServer(port: number, options?: ServerOptions): Server {
    if (!this.adapterConstructor) {
      throw new Error('RedisIoAdapter must connect before creating the server');
    }

    const configuredOrigins = this.config.get<string>('WS_CORS_ORIGINS');
    const allowedOrigins = (configuredOrigins ?? 'http://localhost:4200')
      .split(',')
      .map((origin) => origin.trim())
      .filter(Boolean);
    const allowLocalNetworkOrigins = !configuredOrigins;

    const server = super.createIOServer(port, {
      ...options,
      cors: {
        credentials: true,
        origin: (
          origin: string | undefined,
          callback: (error: Error | null, allow?: boolean) => void,
        ) => {
          const allowed =
            !origin ||
            allowedOrigins.includes(origin) ||
            (allowLocalNetworkOrigins && isLocalNetworkFrontendOrigin(origin));
          callback(
            allowed ? null : new Error('WebSocket origin is not allowed'),
            allowed,
          );
        },
      },
      maxHttpBufferSize: 64 * 1024, // Max message size
      perMessageDeflate: false, // Disable compression (faster but uses more bandwidth)
      transports: ['websocket'],
    }) as Server;

    server.adapter(this.adapterConstructor);
    return server;
  }

  override async close(server: Server): Promise<void> {
    this.health.setRedisReady(false);
    await super.close(server);

    await Promise.all(
      [this.pubClient, this.subClient]
        .filter((client): client is RedisConnection => Boolean(client?.isOpen))
        .map((client) => client.close()),
    );
  }
}

function isLocalNetworkFrontendOrigin(origin: string): boolean {
  try {
    const url = new URL(origin);
    if (!['http:', 'https:'].includes(url.protocol) || url.port !== '4200') {
      return false;
    }

    const hostname = url.hostname.toLowerCase();
    return (
      hostname === 'localhost' ||
      hostname === '127.0.0.1' ||
      hostname === '::1' ||
      hostname.endsWith('.local') ||
      /^10(?:\.\d{1,3}){3}$/.test(hostname) ||
      /^192\.168(?:\.\d{1,3}){2}$/.test(hostname) ||
      /^172\.(?:1[6-9]|2\d|3[01])(?:\.\d{1,3}){2}$/.test(hostname)
    );
  } catch {
    return false;
  }
}
