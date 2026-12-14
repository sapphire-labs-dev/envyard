package com.acme.tracking;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VerticleBase;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.consul.ConsulClient;
import io.vertx.ext.consul.ConsulClientOptions;
import io.vertx.ext.consul.KeyValue;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;
import java.net.URI;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;

/** Keeps the positions of the vehicles in CrateDB and publishes those above the speed limit of their zone. */
public class TrackingApplication extends VerticleBase {

  private ConsulClient consul;
  private WebClient http;
  private Pool crate;
  private KafkaProducer<String, String> kafka;

  public static void main(String[] args) {
    Vertx vertx = Vertx.vertx();
    vertx.deployVerticle(new TrackingApplication()).onFailure(e -> {
      e.printStackTrace();
      System.exit(1);
    });
  }

  @Override
  public Future<?> start() {
    consul = ConsulClient.create(vertx, new ConsulClientOptions(URI.create(System.getenv("CONSUL_URL"))));
    http = WebClient.create(vertx);
    // CrateDB speaks the protocol of PostgreSQL.
    crate = PgBuilder.pool().connectingTo(PgConnectOptions.fromUri(System.getenv("CRATE_URL"))).using(vertx).build();
    kafka = KafkaProducer.create(vertx, Map.of(
        "bootstrap.servers", System.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
        "value.serializer", "org.apache.kafka.common.serialization.StringSerializer",
        "acks", "all"));

    Router router = Router.router(vertx);
    router.get("/health").handler(ctx -> ctx.response().end());
    router.post("/positions").handler(BodyHandler.create()).handler(this::position);
    return crate.query("""
            CREATE TABLE IF NOT EXISTS positions (vehicle_id TEXT, zone TEXT, speed DOUBLE PRECISION, at TIMESTAMP WITH TIME ZONE)
            CLUSTERED INTO 1 SHARDS WITH (number_of_replicas = 0)""").execute()
        .compose(done -> vertx.createHttpServer().requestHandler(router).listen(8080));
  }

  private void position(RoutingContext ctx) {
    JsonObject body = ctx.body().asJsonObject();
    String id = body.getString("vehicleId");
    String zoneId = body.getString("zone");
    double speed = body.getDouble("speed");

    Future<JsonObject> vehicle = vehicle(id);
    Future<KeyValue> zone = consul.getValue("fleet/zones/" + zoneId);
    Future<KeyValue> tolerance = consul.getValue("fleet/tracking/tolerance");
    Future.all(vehicle, zone, tolerance).compose(all -> {
      if (vehicle.result() == null || !zone.result().isPresent()) {
        return ctx.response().setStatusCode(422).end();
      }
      if (vehicle.result().getBoolean("blocked")) {
        return ctx.response().setStatusCode(409).end();
      }
      JsonObject rules = new JsonObject(zone.result().getValue());
      double limit = rules.getDouble("limit");
      boolean speeding = speed > limit + Double.parseDouble(tolerance.result().getValue());
      return crate.preparedQuery("INSERT INTO positions (vehicle_id, zone, speed, at) VALUES ($1, $2, $3, $4)")
          .execute(Tuple.of(id, zoneId, speed, OffsetDateTime.now(ZoneOffset.UTC)))
          .compose(done -> speeding ? publish(id, zoneId, speed, limit) : Future.succeededFuture())
          .compose(done -> ctx.response().setStatusCode(201).putHeader("Content-Type", "application/json").end(
              new JsonObject().put("zone", rules.getString("name")).put("limit", limit).put("speeding", speeding).encode()));
    }).onFailure(ctx::fail);
  }

  /** The vehicle, from an instance of the service vehicles that is healthy in Consul; null if it does not exist. */
  private Future<JsonObject> vehicle(String id) {
    return consul.healthServiceNodes("vehicles", true).compose(found -> {
      if (found.getList().isEmpty()) {
        return Future.failedFuture("vehicles is not in Consul");
      }
      var service = found.getList().getFirst().getService();
      return http.get(service.getPort(), service.getAddress(), "/vehicles/" + id).send();
    }).compose(res -> switch (res.statusCode()) {
      case 200 -> Future.succeededFuture(res.bodyAsJsonObject());
      case 404 -> Future.succeededFuture();
      default -> Future.failedFuture("vehicles answered " + res.statusCode());
    });
  }

  private Future<?> publish(String id, String zone, double speed, double limit) {
    JsonObject event = new JsonObject().put("vehicleId", id).put("zone", zone).put("speed", speed).put("limit", limit);
    return kafka.send(KafkaProducerRecord.create("speeding", id, event.encode()));
  }
}
