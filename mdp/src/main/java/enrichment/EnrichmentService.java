package enrichment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import common.Invoice;
import common.InvoiceItem;
import com.rabbitmq.client.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class EnrichmentService {

    private static final String EXCHANGE_NAME = "invoice_exchange";

    private static final String QUEUE_VALIDATED = "enrichment_queue";
    private static final String QUEUE_RETRY = "enrichment_retry_queue";

    private static final String ROUTING_KEY_VALIDATED = "invoices.validated";
    private static final String ROUTING_KEY_ENRICHED = "invoices.enriched";
    private static final String ROUTING_KEY_RETRY = "invoices.retry";
    private static final String ROUTING_KEY_FAILED = "invoices.failed";

    private static final int MAX_RETRIES = 3;
    private static final int RETRY_DELAY_SECONDS = 30;

    private static final JedisPool jedisPool = new JedisPool("localhost", 6379);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(10)).build();

    private static final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);

    private static Channel channel;
    private static Channel publishChannel;

    private static double fetchRateFromApi(String currency) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("https://open.er-api.com/v6/latest/BAM"))
                .timeout(java.time.Duration.ofSeconds(15))
                .GET()
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        if (response.statusCode() != 200) {
            throw new IllegalStateException("REST API vratio status: " + response.statusCode());
        }

        JsonNode jsonResponse = objectMapper.readTree(response.body());
        JsonNode ratesNode = jsonResponse.get("rates");

        if (ratesNode == null || !ratesNode.has(currency)) {
            throw new IllegalArgumentException("API ne sadrzi kurs za valutu: " + currency);
        }

        double rateInBam = ratesNode.get(currency).asDouble();
        if (!Double.isFinite(rateInBam) || rateInBam <= 0) throw new IOException("Neispravan kurs");
        return 1.0 / rateInBam;
    }

    private static double resolveRateAndSetFields(ObjectNode invoiceNode, Invoice invoice) throws Exception {
        String currency = invoice.getCurrency().toUpperCase();
        double rate;
        String rateSource;

        if ("BAM".equals(currency)) {
            rate = 1.0;
            rateSource = "CACHE";
        } else {
            String todayStr = LocalDate.now().toString();
            String redisKey = "rate:" + currency + ":" + todayStr;

            try (Jedis jedis = jedisPool.getResource()) {
                if (jedis.exists(redisKey)) {
                    rate = Double.parseDouble(jedis.get(redisKey));
                    rateSource = "CACHE";
                    System.out.println("[Enrichment] Kurs za " + currency + " preuzet iz CACHE-a: " + rate);
                } else {
                    rate = fetchRateFromApi(currency);
                    rateSource = "API";
                    System.out.println("[Enrichment] Kurs za " + currency + " preuzet sa API-ja: " + rate);

                    jedis.set(redisKey, String.valueOf(rate));
                    jedis.expire(redisKey, 3600);
                }
            }
        }

        double totalOriginal = 0;
        for (InvoiceItem item : invoice.getItems()) {
            totalOriginal += item.getQuantity() * item.getUnitPrice();
        }
        double totalBAM = Math.round((totalOriginal * rate) * 100.0) / 100.0;

        invoiceNode.put("totalBAM", totalBAM);
        invoiceNode.put("rateSource", rateSource);

        return totalBAM;
    }

    private static synchronized void publish(String routingKey, String message) throws Exception {
        publishChannel.basicPublish(EXCHANGE_NAME, routingKey, MessageProperties.PERSISTENT_TEXT_PLAIN, message.getBytes("UTF-8"));
        publishChannel.waitForConfirmsOrDie(10000);
    }

    private static void handleValidatedMessage(Channel ch, Delivery delivery) throws IOException {
        String message = new String(delivery.getBody(), "UTF-8");
        long deliveryTag = delivery.getEnvelope().getDeliveryTag();

        try {
            JsonNode rootNode = objectMapper.readTree(message);
            Invoice invoice = objectMapper.treeToValue(rootNode, Invoice.class);

            System.out.println("[Enrichment] Obrada fakture ID: " + invoice.getId()
                    + " [" + invoice.getCurrency().toUpperCase() + "]");

            ObjectNode objectNode = (ObjectNode) rootNode;
            resolveRateAndSetFields(objectNode, invoice);

            String enrichedJson = objectMapper.writeValueAsString(objectNode);
            publish(ROUTING_KEY_ENRICHED, enrichedJson);
            System.out.println("[Enrichment] Faktura " + invoice.getId() + " obogacena i poslata na " + ROUTING_KEY_ENRICHED);

            ch.basicAck(deliveryTag, false);
        } catch (Exception e) {
            System.err.println("[Enrichment] API nedostupan ili greska: " + e.getMessage());
            if (scheduleRetry(message, 0)) ch.basicAck(deliveryTag, false);
            else ch.basicNack(deliveryTag, false, true);
        }
    }

    private static void handleRetryMessage(Channel ch, Delivery delivery) throws IOException {
        String message = new String(delivery.getBody(), "UTF-8");
        long deliveryTag = delivery.getEnvelope().getDeliveryTag();

        Map<String, Object> headers = delivery.getProperties().getHeaders();
        int retryCount = 0;
        if (headers != null && headers.containsKey("retryCount")) {
            retryCount = ((Number) headers.get("retryCount")).intValue();
        }


        System.out.println("[Retry] Primljena poruka za odgodjeni pokusaj (trenutni retryCount=" + retryCount
                + "). Cekam " + RETRY_DELAY_SECONDS + "s...");

        final int currentRetryCount = retryCount;
        scheduler.schedule(() -> {
            boolean sent = attemptRetry(message, currentRetryCount);
            try {
                if (sent) ch.basicAck(deliveryTag, false);
                else ch.basicNack(deliveryTag, false, true);
            } catch (IOException e) { e.printStackTrace(); }
        }, RETRY_DELAY_SECONDS, TimeUnit.SECONDS);
    }

    private static boolean attemptRetry(String message, int retryCount) {
        try {
            JsonNode rootNode = objectMapper.readTree(message);
            Invoice invoice = objectMapper.treeToValue(rootNode, Invoice.class);

            System.out.println("[Retry] Pokusaj ponovnog dohvatanja kursa za fakturu " + invoice.getId()
                    + " (retryCount=" + retryCount + ")");

            ObjectNode objectNode = (ObjectNode) rootNode;
            resolveRateAndSetFields(objectNode, invoice);

            String enrichedJson = objectMapper.writeValueAsString(objectNode);
            publish(ROUTING_KEY_ENRICHED, enrichedJson);
            System.out.println("[Retry] USPJEH - faktura " + invoice.getId() + " obogacena nakon retry-ja i poslata na "
                    + ROUTING_KEY_ENRICHED);
            return true;

        } catch (Exception e) {
            System.err.println("[Retry] Neuspjesan pokusaj: " + e.getMessage());
            return scheduleRetry(message, retryCount);
        }
    }

    private static synchronized boolean scheduleRetry(String message, int currentRetryCount) {
        try {
            int nextRetryCount = currentRetryCount + 1;

            if (nextRetryCount > MAX_RETRIES) {
                System.err.println("[Retry] Premasen maksimalan broj pokusaja (" + MAX_RETRIES
                        + "). Faktura se salje na " + ROUTING_KEY_FAILED + " sa razlogom RATE_UNAVAILABLE.");

                JsonNode rootNode = objectMapper.readTree(message);
                ObjectNode objectNode = (ObjectNode) rootNode;
                objectNode.put("failReason", "RATE_UNAVAILABLE");
                objectNode.put("retryCount", currentRetryCount);

                publish(ROUTING_KEY_FAILED, objectMapper.writeValueAsString(objectNode));
                return true;
            }

            System.out.println("[Retry] Saljem na topic " + ROUTING_KEY_RETRY + ". Sljedeci pokusaj broj: " + nextRetryCount);

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .deliveryMode(2)
                    .headers(Map.of("retryCount", nextRetryCount))
                    .build();

            publishChannel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_RETRY, props, message.getBytes("UTF-8"));
            publishChannel.waitForConfirmsOrDie(10000);
            return true;

        } catch (Exception e) {
            System.err.println("[Retry] Kriticna greska pri zakazivanju retry-ja: " + e.getMessage());
            return false;
        }
    }

    public static void main(String[] args) {
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost("127.0.0.1");
            Connection connection = factory.newConnection();
            channel = connection.createChannel();
            publishChannel = connection.createChannel();
            publishChannel.confirmSelect();

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);

            channel.queueDeclare(QUEUE_VALIDATED, true, false, false, null);
            channel.queueBind(QUEUE_VALIDATED, EXCHANGE_NAME, ROUTING_KEY_VALIDATED);

            channel.queueDeclare(QUEUE_RETRY, true, false, false, null);
            channel.queueBind(QUEUE_RETRY, EXCHANGE_NAME, ROUTING_KEY_RETRY);

            System.out.println("[Enrichment] Servis pokrenut. Slusam: " + ROUTING_KEY_VALIDATED + " i " + ROUTING_KEY_RETRY);

            DeliverCallback validatedCallback = (consumerTag, delivery) -> handleValidatedMessage(channel, delivery);
            channel.basicConsume(QUEUE_VALIDATED, false, validatedCallback, consumerTag -> {});

            DeliverCallback retryCallback = (consumerTag, delivery) -> handleRetryMessage(channel, delivery);
            channel.basicConsume(QUEUE_RETRY, false, retryCallback, consumerTag -> {});

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
