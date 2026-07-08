import os
import json
import logging
import asyncio
import aio_pika
from typing import Callable, Awaitable, List
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential
from shared.logging_utils import set_correlation_id, setup_logger

logger = setup_logger("rabbit_utils")

USE_MOCK = os.environ.get("USE_MOCK", "false").lower() == "true"

class MockRabbitMQClient:
    """
    In-memory Mock Event Broker that simulates RabbitMQ routing.
    Used for local testing when Docker/RabbitMQ is unavailable.
    """
    _subscribers = []  # List of tuples: (queue_name, routing_key, handler)

    def __init__(self, amqp_url: str):
        self.amqp_url = amqp_url
        self.channel = self
        self.connection = self
        self.is_closed = False

    async def connect(self):
        logger.info("Mock RabbitMQ Client: Connected (In-Memory)")
        return self

    async def close(self):
        self.is_closed = True
        logger.info("Mock RabbitMQ Client: Closed")

    async def publish(self, routing_key: str, event_data: dict, correlation_id: str):
        logger.info(f"Mock RabbitMQ: Publishing to '{routing_key}' [Correlation: {correlation_id}]")
        # Run subscribers asynchronously to mimic broker message dispatching
        for q_name, pattern, handler in self._subscribers:
            if self._matches(routing_key, pattern):
                # Create deep copy of payload to mimic serialization/isolation
                payload = json.loads(json.dumps(event_data))
                asyncio.create_task(self._safe_dispatch(handler, payload, routing_key, correlation_id))

    def _matches(self, routing_key: str, pattern: str) -> bool:
        if pattern == "#" or pattern == "*":
            return True
        if "#" in pattern:
            prefix = pattern.split("#")[0]
            return routing_key.startswith(prefix)
        return routing_key == pattern

    async def _safe_dispatch(self, handler: Callable, payload: dict, routing_key: str, correlation_id: str):
        set_correlation_id(correlation_id)
        try:
            # Simulate slight network latency
            await asyncio.sleep(0.1)
            # Re-apply tenacity retries in mock mode to simulate resilience
            retryer = AsyncRetrying(
                stop=stop_after_attempt(3),
                wait=wait_exponential(multiplier=0.5, min=1, max=3),
                reraise=True
            )
            await retryer(handler, payload)
        except Exception as e:
            logger.error(f"Mock RabbitMQ: Event delivery failed to handler for key '{routing_key}'. Error: {e}")

    async def start_listening(
        self, 
        queue_name: str, 
        routing_keys: List[str], 
        handler: Callable[[dict], Awaitable[None]]
    ):
        for key in routing_keys:
            self._subscribers.append((queue_name, key, handler))
            logger.info(f"Mock RabbitMQ: Bound queue '{queue_name}' to key '{key}'")


# Conditionally swap client implementation if mock mode is requested
if USE_MOCK:
    RabbitMQClient = MockRabbitMQClient
else:
    class RabbitMQClient:
        """
        RabbitMQ connection manager and helper for pub/sub operations.
        Handles exchange definitions, DLX/DLQ configurations, message routing,
        and message consuming with tenacity-based retry logic.
        """
        def __init__(self, amqp_url: str):
            self.amqp_url = amqp_url
            self.connection = None
            self.channel = None
            self.exchange = None
            self.dlx_exchange = None

        async def connect(self):
            """Connect to RabbitMQ with retry mechanism for handling startup lag."""
            retries = 15
            for i in range(retries):
                try:
                    self.connection = await aio_pika.connect_robust(self.amqp_url)
                    self.channel = await self.connection.channel()
                    
                    # Fair dispatch: process one message at a time per consumer
                    await self.channel.set_qos(prefetch_count=1)
                    
                    # Declare the main topic exchange for core microservice communications
                    self.exchange = await self.channel.declare_exchange(
                        "order_pipeline", type=aio_pika.ExchangeType.TOPIC, durable=True
                    )
                    
                    # Declare the Dead Letter Exchange (DLX)
                    self.dlx_exchange = await self.channel.declare_exchange(
                        "dlx_exchange", type=aio_pika.ExchangeType.TOPIC, durable=True
                    )
                    
                    # Bind the main Dead Letter Queue to the DLX
                    dlq_queue = await self.channel.declare_queue("dead_letter_queue", durable=True)
                    await dlq_queue.bind(self.dlx_exchange, routing_key="dlq.#")
                    
                    logger.info("Successfully connected to RabbitMQ and initialized exchanges")
                    return
                except Exception as e:
                    logger.warning(f"Failed to connect to RabbitMQ (attempt {i+1}/{retries}): {e}")
                    await asyncio.sleep(2)
            raise RuntimeError("Failed to connect to RabbitMQ after maximum retries")

        async def close(self):
            """Gracefully close the RabbitMQ connection."""
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
                logger.info("RabbitMQ connection closed")

        async def publish(self, routing_key: str, event_data: dict, correlation_id: str):
            """
            Publish a message to the main exchange.
            Injects the correlation ID into headers and message properties.
            """
            if not self.channel or self.channel.is_closed:
                await self.connect()
                
            body = json.dumps(event_data).encode("utf-8")
            message = aio_pika.Message(
                body=body,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers={"correlation_id": correlation_id},
                correlation_id=correlation_id
            )
            await self.exchange.publish(message, routing_key=routing_key)
            logger.info(
                f"Successfully published event to routing key '{routing_key}'", 
                extra={"pub_routing_key": routing_key, "correlation_id": correlation_id}
            )

        async def start_listening(
            self, 
            queue_name: str, 
            routing_keys: List[str], 
            handler: Callable[[dict], Awaitable[None]]
        ):
            """
            Subscribes to specific routing keys on a queue.
            Configures dead-letter routing to DLX on queue creation.
            Wraps message consumption in tenacity-based exponential backoff retries.
            """
            if not self.channel or self.channel.is_closed:
                await self.connect()

            # Declare the service queue, directing failures to the DLX
            queue = await self.channel.declare_queue(
                queue_name,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "dlx_exchange",
                    "x-dead-letter-routing-key": f"dlq.{queue_name}"
                }
            )

            for key in routing_keys:
                await queue.bind(self.exchange, routing_key=key)
                logger.info(f"Bound queue '{queue_name}' to routing key '{key}'")

            async def on_message(message: aio_pika.IncomingMessage):
                # process(requeue=False) auto-rejects to DLX on unhandled exceptions
                async with message.process(requeue=False):
                    # Retrieve correlation ID and set it in contextvars for logging
                    correlation_id = message.headers.get("correlation_id", message.correlation_id or "")
                    set_correlation_id(correlation_id)
                    
                    try:
                        payload = json.loads(message.body.decode("utf-8"))
                    except Exception as e:
                        logger.error(
                            f"Malformed JSON body. Routing to DLQ. Error: {e}",
                            extra={"raw_message": message.body}
                        )
                        raise
                    
                    logger.info(
                        f"Received message from queue '{queue_name}' with routing key '{message.routing_key}'",
                        extra={"routing_key": message.routing_key}
                    )

                    # Retry handler with exponential backoff (up to 3 attempts)
                    retryer = AsyncRetrying(
                        stop=stop_after_attempt(3),
                        wait=wait_exponential(multiplier=1, min=2, max=10),
                        reraise=True
                    )
                    
                    try:
                        await retryer(handler, payload)
                    except Exception as e:
                        logger.error(
                            f"Event handling failed after retries. Routing message to DLQ '{queue_name}.dlq'. Error: {e}",
                            extra={"payload": payload}
                        )
                        # Raising forces the message context manager to reject and DLQ the message
                        raise

            await queue.consume(on_message)
            logger.info(f"Started consuming messages from queue '{queue_name}'")

