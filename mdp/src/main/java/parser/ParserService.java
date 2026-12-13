package parser;

import com.fasterxml.jackson.databind.ObjectMapper;
import common.*;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class ParserService {
    private static final int PORT = 8080;
    private static final JedisPool jedisPool = new JedisPool("localhost", 6379);

    private static final String EXCHANGE_NAME = "invoice_exchange";
    private static Connection mqConnection;
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) {
        initRabbitMQ();

        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            System.out.println("[Parser] Slusam na portu " + PORT + "...");

            while (true) {
                Socket clientSocket = serverSocket.accept();
                new Thread(() -> handleClient(clientSocket)).start();
            }
        } catch (IOException e) {
            System.err.println("[Parser] Kritična greska na serveru: " + e.getMessage());
        } finally {
            try { if (mqConnection != null) mqConnection.close(); } catch (IOException ignored) {}
        }
    }

    private static void initRabbitMQ() {
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost("localhost");
            mqConnection = factory.newConnection();

            try (Channel channel = mqConnection.createChannel()) {
                channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);
            }
            System.out.println("[Parser] Uspjesno povezan na RabbitMQ.");
        } catch (Exception e) {
            System.err.println("[Parser] Greska pri povezivanju na RabbitMQ: " + e.getMessage());
        }
    }

    private static void handleClient(Socket socket) {
        String threadName = Thread.currentThread().getName();
        try (DataInputStream in = new DataInputStream(socket.getInputStream());
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            socket.setSoTimeout(30000);
            int xmlLength = in.readInt();
            if (xmlLength <= 0 || xmlLength > 10 * 1024 * 1024) throw new IOException("Nedozvoljena XML duzina");

            byte[] receivedXmlBytes = new byte[xmlLength];
            in.readFully(receivedXmlBytes);

            byte[] receivedHashBytes = new byte[32];
            in.readFully(receivedHashBytes);


            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] calculatedHash = digest.digest(receivedXmlBytes);

            if (!Arrays.equals(receivedHashBytes, calculatedHash)) {
                System.err.println("[Parser][" + threadName + "] Greska: SHA-256 hash se ne poklapa! Prekid obrade.");
                return;
            }
            System.out.println("[Parser][" + threadName + "] Integritet OK (SHA-256 verifikovan).");

            Invoice invoice = parseXml(receivedXmlBytes);
            if (invoice == null || invoice.getId() == null) {
                System.err.println("[Parser][" + threadName + "] Greska: Nevalidan XML ili nedostaje ID.");
                return;
            }

            synchronized (invoice.getId().intern()) {
            try (Jedis jedis = jedisPool.getResource()) {
                String redisKey = "invoice_status:" + invoice.getId();
                if (jedis.exists(redisKey)) {
                    out.println("ACK_RECEIVED");
                    System.err.println("[Parser][" + threadName + "] ODBACENO: Faktura " + invoice.getId() + " je već procesirana.");
                    return;
                }
            }

            System.out.println("[Parser][" + threadName + "] Saljem na RMI validaciju fakturu: " + invoice.getId());
            Registry registry = LocateRegistry.getRegistry("localhost", 1099);
            ValidationService validator = (ValidationService) registry.lookup("ValidationService");

            ValidationResult result = validator.validate(invoice);
            System.out.println("[Parser][" + threadName + "] RMI Rezultat za " + invoice.getId() + ": " + result);

            String routingKey = result.isValid() ? "invoices.validated" : "invoices.rejected";

            String jsonMessage;
            if (result.isValid()) {
                jsonMessage = objectMapper.writeValueAsString(invoice);
            } else {
                com.fasterxml.jackson.databind.node.ObjectNode invoiceNode =
                        (com.fasterxml.jackson.databind.node.ObjectNode) objectMapper.valueToTree(invoice);
                com.fasterxml.jackson.databind.node.ArrayNode errorsNode = invoiceNode.putArray("errors");
                for (String err : result.getErrors()) {
                    errorsNode.add(err);
                }
                invoiceNode.put("validatorTimestamp", result.getValidatorTimestamp());
                jsonMessage = objectMapper.writeValueAsString(invoiceNode);
            }

            publishToMQ(routingKey, jsonMessage);
            System.out.println("[Parser][" + threadName + "] Poruka poslata na MQ topik: " + routingKey);

            try (Jedis jedis = jedisPool.getResource()) {
                jedis.set("invoice_status:" + invoice.getId(), result.isValid() ? "VALIDATED" : "REJECTED");
            }
            out.println("ACK_RECEIVED");
            }

        } catch (Exception e) {
            System.err.println("[Parser][" + threadName + "] Greska u obradi: " + e.getMessage());
            e.printStackTrace();
        } finally {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private static void publishToMQ(String routingKey, String message) throws Exception {
        if (mqConnection == null) {
            System.err.println("[Parser] Nemam vezu sa RabbitMQ! Poruka nije poslata.");
            throw new IOException("RabbitMQ nije povezan");
        }
        try (Channel channel = mqConnection.createChannel()) {
            channel.confirmSelect();
            channel.basicPublish(EXCHANGE_NAME, routingKey, com.rabbitmq.client.MessageProperties.PERSISTENT_TEXT_PLAIN, message.getBytes("UTF-8"));
            channel.waitForConfirmsOrDie(10000);
        } catch (Exception e) {
            System.err.println("[Parser] Greska pri slanju na MQ: " + e.getMessage());
            throw e;
        }
    }

    private static Invoice parseXml(byte[] xmlBytes) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            Document doc = factory.newDocumentBuilder().parse(new ByteArrayInputStream(xmlBytes));
            doc.getDocumentElement().normalize();

            Invoice invoice = new Invoice();
            invoice.setId(doc.getElementsByTagName("id").item(0).getTextContent());
            invoice.setCurrency(doc.getElementsByTagName("currency").item(0).getTextContent());
            invoice.setDate(doc.getElementsByTagName("date").item(0).getTextContent());

            Element clientElem = (Element) doc.getElementsByTagName("client").item(0);
            Client client = new Client(
                    clientElem.getElementsByTagName("name").item(0).getTextContent(),
                    clientElem.getElementsByTagName("jib").item(0).getTextContent(),
                    clientElem.getElementsByTagName("email").item(0).getTextContent()
            );
            invoice.setClient(client);

            List<InvoiceItem> itemsList = new ArrayList<>();
            NodeList items = doc.getElementsByTagName("item");
            for (int i = 0; i < items.getLength(); i++) {
                Element itemElem = (Element) items.item(i);
                itemsList.add(new InvoiceItem(
                        itemElem.getElementsByTagName("description").item(0).getTextContent(),
                        Integer.parseInt(itemElem.getElementsByTagName("quantity").item(0).getTextContent()),
                        Double.parseDouble(itemElem.getElementsByTagName("unitPrice").item(0).getTextContent())
                ));
            }
            invoice.setItems(itemsList);
            return invoice;
        } catch (Exception e) {
            System.err.println("[Parser] Greska kod XML parsiranja: " + e.getMessage());
            return null;
        }
    }
}
