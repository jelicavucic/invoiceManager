package aggregator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.*;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.io.IOException;
import java.io.OutputStream;
import java.net.*;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

public class AggregatorService {
    private static final String EXCHANGE_NAME = "invoice_exchange";
    private static final String QUEUE_NAME = "aggregator_queue";
    private static final String ROUTING_KEY_PATTERN = "invoices.*";

    private static final String MULTICAST_ADDRESS = "239.0.0.1";
    private static final int MULTICAST_PORT = 4446;
    private static final int HTTP_PORT = 8081;

    private static final JedisPool jedisPool = new JedisPool("localhost", 6379);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private static void processApprovedInvoice(JsonNode rootNode, String invoiceId, String originalJson) throws Exception {
        JsonNode clientNode = rootNode.has("client") ? rootNode.get("client") : rootNode.get("invoice").get("client");
        String jib = clientNode.get("jib").asText();
        String clientName = clientNode.get("name").asText();
        double totalBAM = rootNode.has("totalBAM") ? rootNode.get("totalBAM").asDouble() : rootNode.get("invoice").get("totalBAM").asDouble();

        try (Jedis jedis = jedisPool.getResource()) {
            String redisKey = "client:" + jib;

            String currentTotalStr = jedis.hget(redisKey, "totalBAM");
            String currentCountStr = jedis.hget(redisKey, "count");

            double currentTotal = currentTotalStr != null ? Double.parseDouble(currentTotalStr) : 0.0;
            int currentCount = currentCountStr != null ? Integer.parseInt(currentCountStr) : 0;

            double newTotal = currentTotal + totalBAM;
            int newCount = currentCount + 1;
            String timestamp = Instant.now().toString();

            Map<String, String> clientStats = new HashMap<>();
            clientStats.put("totalBAM", String.valueOf(newTotal));
            clientStats.put("count", String.valueOf(newCount));
            clientStats.put("lastInvoiceId", invoiceId);
            clientStats.put("lastUpdated", timestamp);

            try (redis.clients.jedis.Transaction transaction = jedis.multi()) {
                transaction.hset(redisKey, clientStats);
                transaction.set("invoice:" + invoiceId, originalJson);
                transaction.exec();
            }
            System.out.println("[Aggregator] Azuriran Redis Hash za klijenta: " + redisKey);

            ObjectNode udpJson = objectMapper.createObjectNode();
            udpJson.put("invoiceId", invoiceId);
            udpJson.put("clientName", clientName);
            udpJson.put("totalBAM", totalBAM);
            udpJson.put("status", "APPROVED");
            udpJson.put("timestamp", timestamp);

            sendUdpMulticast(objectMapper.writeValueAsString(udpJson));
        }
    }

    private static void sendUdpMulticast(String jsonPayload) {
        try (MulticastSocket socket = new MulticastSocket()) {
            InetAddress group = InetAddress.getByName(MULTICAST_ADDRESS);
            NetworkInterface netIf = common.MulticastConfig.networkInterface();
            socket.setNetworkInterface(netIf);

            byte[] buffer = jsonPayload.getBytes("UTF-8");
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length, group, MULTICAST_PORT);
            socket.send(packet);
            System.out.println("[Aggregator] UDP Multicast JSON je poslat.");
        } catch (Exception e) {
            System.err.println("UDP Multicast greska: " + e.getMessage());
        }
    }

    private static void startRestApi() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(HTTP_PORT), 0);

            server.createContext("/api/invoices", exchange -> {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");

                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getQuery();
                String response = "[]";

                try (Jedis jedis = jedisPool.getResource()) {
                    if (path.matches("/api/invoices/[^/]+")) {
                        String id = path.substring(path.lastIndexOf("/") + 1);
                        String data = jedis.get("invoice:" + id);
                        response = (data != null) ? data : "{\"error\": \"Faktura nije pronadjena\"}";
                    }

                    else {
                        java.util.Set<String> keys = jedis.keys("invoice:*");
                        com.fasterxml.jackson.databind.node.ArrayNode arrayNode = objectMapper.createArrayNode();

                        String targetStatus = null;
                        if (query != null && query.contains("status=")) {
                            for (String parameter : query.split("&")) {
                                if (parameter.startsWith("status=")) targetStatus = URLDecoder.decode(parameter.substring(7), java.nio.charset.StandardCharsets.UTF_8).toUpperCase(java.util.Locale.ROOT);
                            }
                        }

                        for (String key : keys) {
                            String rawJson = jedis.get(key);
                            JsonNode node = objectMapper.readTree(rawJson);

                            String actualStatus = node.path("status").asText("PENDING");

                            if (targetStatus == null || actualStatus.equals(targetStatus)) {
                                arrayNode.add(node);
                            }
                        }
                        response = objectMapper.writeValueAsString(arrayNode);
                    }
                } catch (Exception e) {
                    response = "{\"error\": \"" + e.getMessage() + "\"}";
                }

                byte[] bytes = response.getBytes("UTF-8");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });

            server.createContext("/api/clients/", exchange -> {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");

                String path = exchange.getRequestURI().getPath();
                String response = "{}";

                if (path.endsWith("/summary")) {
                    String[] parts = path.split("/");
                    if (parts.length >= 4) {
                        String jib = parts[3];
                        try (Jedis jedis = jedisPool.getResource()) {
                            Map<String, String> data = jedis.hgetAll("client:" + jib);
                            if (data != null && !data.isEmpty()) {
                                response = objectMapper.writeValueAsString(data);
                            } else {
                                response = "{\"error\": \"Klijent sa tim JIB-om nema obradjenih faktura.\"}";
                            }
                        } catch (Exception e) {
                            response = "{\"error\": \"" + e.getMessage() + "\"}";
                        }
                    }
                }

                byte[] bytes = response.getBytes("UTF-8");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });

            server.createContext("/api/stats", exchange -> {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");

                String response;
                try (Jedis jedis = jedisPool.getResource()) {
                    java.util.Set<String> keys = jedis.keys("invoice:*");
                    int totalInvoices = keys.size();
                    double totalBAM = 0;
                    int pendingCount = 0;

                    for (String key : keys) {
                        String rawJson = jedis.get(key);
                        JsonNode node = objectMapper.readTree(rawJson);
                        double amt = node.has("totalBAM") ? node.get("totalBAM").asDouble() : 0;
                        totalBAM += amt;

                        if ("PENDING".equals(node.path("status").asText())) {
                            pendingCount++;
                        }
                    }

                    double average = totalInvoices > 0 ? (totalBAM / totalInvoices) : 0;

                    ObjectNode statsNode = objectMapper.createObjectNode();
                    statsNode.put("ukupnoFaktura", totalInvoices);
                    statsNode.put("ukupnoBAM", totalBAM);
                    statsNode.put("prosjecanIznos", average);
                    statsNode.put("brojPending", pendingCount);

                    response = objectMapper.writeValueAsString(statsNode);
                } catch (Exception e) {
                    response = "{\"error\": \"" + e.getMessage() + "\"}";
                }

                byte[] bytes = response.getBytes("UTF-8");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });

            server.setExecutor(null);
            server.start();
            System.out.println("[REST API] Server uspjesno pokrenut na portu " + HTTP_PORT);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public static  void main(String[] args) {
        startRestApi();

        try {
            com.rabbitmq.client.ConnectionFactory factory = new com.rabbitmq.client.ConnectionFactory();
            factory.setHost("localhost");

            factory.setUsername("guest");
            factory.setPassword("guest");

            com.rabbitmq.client.Connection connection = factory.newConnection();
            com.rabbitmq.client.Channel channel = connection.createChannel();

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);
            channel.queueDeclare(QUEUE_NAME, true, false, false, null);
            channel.queueBind(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY_PATTERN);

            System.out.println("[Agregator] Pokrenut. Slusam sve topike...");

            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String routingKey = delivery.getEnvelope().getRoutingKey();
                String message = new String(delivery.getBody(), "UTF-8");

                try {
                    JsonNode rootNode = objectMapper.readTree(message);
                    String invoiceId = rootNode.has("id") ? rootNode.get("id").asText() : rootNode.get("invoice").get("id").asText();

                    try (Jedis jedis = jedisPool.getResource()) {
                        String status = switch (routingKey) {
                            case "invoices.approved" -> "APPROVED";
                            case "invoices.rejected" -> "REJECTED";
                            case "invoices.failed" -> "FAILED";
                            case "invoices.pending_approval" -> "PENDING";
                            case "invoices.enriched" -> "ENRICHED";
                            case "invoices.retry" -> "RETRY";
                            default -> "VALIDATED";
                        };
                        String previous = jedis.get("invoice:" + invoiceId);
                        if (previous != null) {
                            String oldStatus = objectMapper.readTree(previous).path("status").asText();
                            if (java.util.Set.of("APPROVED", "REJECTED", "FAILED").contains(oldStatus)
                                    || statusRank(oldStatus) > statusRank(status)) {
                                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                                return;
                            }
                        }
                        ((ObjectNode) rootNode).put("status", status);
                        message = objectMapper.writeValueAsString(rootNode);
                        if ("invoices.approved".equals(routingKey)) {
                            processApprovedInvoice(rootNode, invoiceId, message);
                        }
                        jedis.set("invoice:" + invoiceId, message);
                    }
                    System.out.println("[Aggregator] Sacuvan kompletan zapis u Redis za fakturu: " + invoiceId);


                } catch (Exception e) {
                    System.err.println("[Aggregator] Greska pri obradi: " + e.getMessage());
                    channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                    return;
                }

                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            };
            channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> {});
            } catch (Exception e) {
            e.printStackTrace();
        }
        }
    private static int statusRank(String status) {
        return switch (status) {
            case "APPROVED", "REJECTED", "FAILED" -> 4;
            case "PENDING" -> 3;
            case "ENRICHED" -> 2;
            case "RETRY" -> 1;
            default -> 0;
        };
    }
    }

