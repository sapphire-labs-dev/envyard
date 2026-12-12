// reviews keeps the reviews of products in MongoDB. A review and the rating of its product change in one transaction.
// It also exports them to a bucket and imports the files that others leave under imports/ there.
import { createServer } from "node:http";
import {
  CopyObjectCommand, DeleteObjectCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client,
} from "@aws-sdk/client-s3";
import { MongoClient } from "mongodb";

const client = new MongoClient(process.env.MONGODB_URL);
await client.connect();
const db = client.db();
const reviews = db.collection("reviews");
const ratings = db.collection("ratings");
await reviews.createIndex({ productId: 1, customerId: 1 }, { unique: true });

const s3 = new S3Client({ forcePathStyle: true }); // the rest comes from the AWS_* variables
const Bucket = process.env.BUCKET;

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

async function exportCsv(productId) {
  const found = await reviews.find({ productId }).sort({ customerId: 1 }).toArray();
  const key = `exports/${productId}/${Date.now()}.csv`;
  const lines = ["customer,stars", ...found.map((r) => `${r.customerId},${r.stars}`)];
  await s3.send(new PutObjectCommand({
    Bucket, Key: key, Body: lines.join("\n") + "\n", ContentType: "text/csv", Metadata: { product: productId },
  }));
  return [201, { key }];
}

async function importFiles() {
  const { Contents = [] } = await s3.send(new ListObjectsV2Command({ Bucket, Prefix: "imports/" }));
  for (const { Key } of Contents) {
    const file = await s3.send(new GetObjectCommand({ Bucket, Key }));
    for (const review of JSON.parse(await file.Body.transformToString())) {
      await create(review);
    }
    await s3.send(new CopyObjectCommand({ Bucket, CopySource: `${Bucket}/${Key}`, Key: Key.replace("imports/", "imported/") }));
    await s3.send(new DeleteObjectCommand({ Bucket, Key }));
  }
}

let stopping = false;
async function importLoop() {
  while (!stopping) {
    await importFiles().catch((error) => console.error("import:", error));
    await new Promise((resolve) => setTimeout(resolve, 500));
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
  const toExport = request.url.match(/^\/products\/([^/]+)\/export$/);
  if (request.method === "POST" && toExport) {
    return exportCsv(decodeURIComponent(toExport[1]));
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

const importing = importLoop();

process.on("SIGTERM", () => {
  stopping = true;
  server.close(async () => {
    await importing;
    await client.close();
  });
});
