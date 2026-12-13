// orders accepts orders over HTTP and publishes them to an exchange of RabbitMQ.
import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import amqp from "amqplib";

const connection = await amqp.connect(process.env.AMQP_URL);
const channel = await connection.createConfirmChannel();
await channel.assertExchange("orders", "topic", { durable: true });

async function create(order) {
  channel.publish("orders", "order.created", Buffer.from(JSON.stringify(order)), {
    contentType: "application/json", correlationId: randomUUID(), persistent: true,
  });
  await channel.waitForConfirms();
}

const server = createServer(async (request, response) => {
  if (request.url === "/health") return response.writeHead(200).end();
  if (request.method !== "POST" || request.url !== "/orders") return response.writeHead(404).end();
  try {
    let body = "";
    for await (const chunk of request) body += chunk;
    await create(JSON.parse(body));
    response.writeHead(202).end();
  } catch (error) {
    console.error(error);
    response.writeHead(500).end();
  }
});
server.listen(8080);

// without its connection it cannot work: Kubernetes starts it again
connection.on("close", () => process.exit(1));
connection.on("error", (error) => console.error("rabbitmq:", error.message));
process.on("SIGTERM", () => process.exit(0));
