package com.acme.vehicles;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VerticleBase;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.consul.CheckOptions;
import io.vertx.ext.consul.CheckStatus;
import io.vertx.ext.consul.ConsulClient;
import io.vertx.ext.consul.ConsulClientOptions;
import io.vertx.ext.consul.ServiceOptions;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.UpdateOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Map;

/** Keeps the vehicles in MongoDB, counts their speeding tickets and blocks those with too many. */
public class VehiclesApplication extends VerticleBase {

  private ConsulClient consul;
  private MongoClient mongo;
  private KafkaProducer<String, String> producer;

  public static void main(String[] args) {
    Vertx vertx = Vertx.vertx();
    vertx.deployVerticle(new VehiclesApplication()).onFailure(e -> {
      e.printStackTrace();
      System.exit(1);
    });
  }

  @Override
  public Future<?> start() {
    String servers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    consul = ConsulClient.create(vertx, new ConsulClientOptions(URI.create(System.getenv("CONSUL_URL"))));
    mongo = MongoClient.createShared(vertx, new JsonObject()
        .put("connection_string", System.getenv("MONGODB_URL"))
        .put("db_name", System.getenv("MONGODB_DATABASE")));
    producer = KafkaProducer.create(vertx, Map.of(
        "bootstrap.servers", servers,
        "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
        "value.serializer", "org.apache.kafka.common.serialization.StringSerializer",
        "acks", "all"));
    KafkaConsumer<String, String> consumer = KafkaConsumer.create(vertx, Map.of(
        "bootstrap.servers", servers,
        "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
        "value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
        "group.id", "vehicles",
        "auto.offset.reset", "earliest"));
    consumer.handler(this::speeding);

    Router router = Router.router(vertx);
    router.get("/health").handler(ctx -> ctx.response().end());
    router.get("/vehicles/:id").handler(this::vehicle);
    return vertx.createHttpServer().requestHandler(router).listen(8080)
        .compose(server -> consumer.subscribe("speeding"))
        .compose(done -> register());
  }

  /** Registers this instance in Consul with its own address, as it does in production. */
  private Future<Void> register() {
    String address;
    try {
      address = InetAddress.getLocalHost().getHostAddress();
    } catch (UnknownHostException e) {
      return Future.failedFuture(e);
    }
    return consul.registerService(new ServiceOptions()
        .setId("vehicles-" + address).setName("vehicles").setAddress(address).setPort(8080)
        .setCheckOptions(new CheckOptions().setHttp("http://" + address + ":8080/health").setInterval("5s")
            .setStatus(CheckStatus.PASSING)));
  }

  private void vehicle(RoutingContext ctx) {
    mongo.findOne("vehicles", new JsonObject().put("_id", ctx.pathParam("id")), null).compose(v -> {
      if (v == null) {
        return ctx.response().setStatusCode(404).end();
      }
      return ctx.json(new JsonObject().put("id", v.getString("_id")).put("plate", v.getString("plate"))
          .put("tickets", v.getInteger("tickets")).put("blocked", v.getBoolean("blocked")));
    }).onFailure(ctx::fail);
  }

  private void speeding(KafkaConsumerRecord<String, String> record) {
    String id = new JsonObject(record.value()).getString("vehicleId");
    JsonObject query = new JsonObject().put("_id", id);
    mongo.findOneAndUpdateWithOptions("vehicles", query, new JsonObject().put("$inc", new JsonObject().put("tickets", 1)),
            new FindOptions(), new UpdateOptions().setReturningNewDocument(true))
        .compose(v -> v == null ? Future.succeededFuture() : consul.getValue("fleet/vehicles/max-tickets").compose(max -> {
          int tickets = v.getInteger("tickets");
          if (tickets < Integer.parseInt(max.getValue())) {
            return Future.succeededFuture();
          }
          return mongo.updateCollection("vehicles", query, new JsonObject().put("$set", new JsonObject().put("blocked", true)))
              .compose(done -> producer.send(KafkaProducerRecord.create("vehicle-blocked", id,
                  new JsonObject().put("vehicleId", id).put("tickets", tickets).encode())));
        }))
        .onFailure(Throwable::printStackTrace);
  }
}
