import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ClientsModule, Transport, ClientProvider } from '@nestjs/microservices';

// Pass just a base name like 'user' or 'chat'
/**
 * Creates a ClientProvider configuration for RabbitMQ with the given service prefix.
 * @param servicePrefix 
 * @returns ClientProvider configuration for RabbitMQ with the given service prefix.
 * 
 * This function generates a ClientProvider configuration for RabbitMQ based on the provided service prefix.
 * It automatically constructs the service name and queue name using the prefix, making it easier to manage multiple services.
 */
const createRabbitMQClient = (servicePrefix: string) => ({
  inject: [ConfigService],
  name: `${servicePrefix.toUpperCase()}_SERVICE`,
  useFactory: (configService: ConfigService): ClientProvider => ({
    transport: Transport.RMQ,
    options: {
      urls: [
        configService.get<string>('RABBITMQ_URL') || 'amqp://localhost:5672',
      ],
      queue: configService.get<string>(`${servicePrefix.toUpperCase()}_QUEUE`) ?? `${servicePrefix}_queue`,
      queueOptions: { durable: true },
    },
  }),
});

@Global()
@Module({
  imports: [
    ClientsModule.registerAsync([
      createRabbitMQClient('user'), // Automatically handles USER_SERVICE, USER_QUEUE, user_queue
      createRabbitMQClient('chat'), // Automatically handles CHAT_SERVICE, CHAT_QUEUE, chat_queue
    ]),
  ],
  exports: [ClientsModule],
})
export class ClientModule {}