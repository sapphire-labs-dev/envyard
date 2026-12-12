// reviews keeps the reviews of products in MongoDB. A review and the rating of its product change in one transaction.
import { createServer } from "node:http";
import { MongoClient } from "mongodb";

const client = new MongoClient(process.env.MONGODB_URL);
await client.connect();
const db = client.db();
const reviews = db.collection("reviews");
const ratings = db.collection("ratings");
await reviews.createIndex({ productId: 1, customerId: 1 }, { unique: true });

const DUPLICATE_KEY = 11000;

async function create({ productId, customerId, stars, comment = null }) {
  try {
    const id = await client.withSession((session) =>
      session.withTransaction(async () => {
        const review = { productId, customerId, stars, comment, createdAt: new Date() };
        const { insertedId } = await reviews.insertOne(review, { session });
        await ratings.updateOne({ _id: productId }, { $inc: { total: stars, count: 1 } }, { upsert: true, session });
        return insertedId;
      }),
    );
    return [201, { id }];
  } catch (error) {
    if (error.code === DUPLICATE_KEY) {
      return [409, { error: "already reviewed" }];
    }
    throw error;
  }
}

async function rating(productId) {
  const found = await ratings.findOne({ _id: productId });
  return [200, found ? { average: found.total / found.count, count: found.count } : { average: 0, count: 0 }];
}

async function handle(request) {
  const product = request.url.match(/^\/products\/([^/]+)\/rating$/);
  if (request.method === "GET" && request.url === "/health") {
    return [200, { status: "up" }];
  }
  if (request.method === "GET" && product) {
    return rating(decodeURIComponent(product[1]));
  }
  if (request.method === "POST" && request.url === "/reviews") {
    let body = "";
    for await (const chunk of request) {
      body += chunk;
    }
    return create(JSON.parse(body));
  }
  return [404, { error: "not found" }];
}

const server = createServer(async (request, response) => {
  let status, body;
  try {
    [status, body] = await handle(request);
  } catch (error) {
    console.error(error);
    [status, body] = [500, { error: "internal error" }];
  }
  response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
}).listen(8080);

process.on("SIGTERM", () => server.close(() => client.close()));
