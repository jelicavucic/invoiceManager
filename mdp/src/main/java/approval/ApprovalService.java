package approval;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.*;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionFactory;

import javax.swing.*;
import javax.swing.border.Border;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.io.IOException;
import java.util.Map;

public class ApprovalService extends JFrame{

    private static final String EXCHANGE_NAME = "invoice_exchange";
    private static final String TOPIC_ENRICHED = "invoices.enriched";
    private static final String TOPIC_PENDING = "invoices.pending_approval";
    private static final String TOPIC_APPROVED = "invoices.approved";
    private static final String TOPIC_REJECTED = "invoices.rejected";

    private static final String QUEUE_CORE = "approval_core_queue";
    private static final String QUEUE_GUI = "approval_gui_queue";

    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static Channel channel;
    private static Channel publishChannel;
    private final Map<String, Long> pendingTags = new java.util.HashMap<>();

    private JTable table;
    private DefaultTableModel tableModel;
    private JButton btnApprove;
    private JButton btnReject;

    public ApprovalService() {
        setTitle("Odobrenje Faktura");
        setSize(700, 400);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);

        tableModel = new DefaultTableModel(new Object[]{"ID Fakture", "Klijent", "Orginalna Valuta", "Ukupno BAM", "JSON"}, 0) {
            @Override public boolean isCellEditable(int row, int column) { return false; }
        };
        table = new JTable(tableModel);

        table.getColumnModel().getColumn(4).setMinWidth(0);
        table.getColumnModel().getColumn(4).setMaxWidth(0);

        btnApprove = new JButton("ODOBRI FAKTURU");
        btnApprove.setBackground(new Color(46, 204, 113));
        btnApprove.setForeground(Color.WHITE);
        btnApprove.setFont(new Font("Arial", Font.BOLD, 12));

        btnReject = new JButton("ODBIJ FAKTURU");
        btnReject.setBackground(new Color(231, 76, 60));
        btnReject.setForeground(Color.WHITE);
        btnReject.setFont(new Font("Arial", Font.BOLD, 12));

        JPanel buttonPanel = new JPanel();
        buttonPanel.add(btnApprove);
        buttonPanel.add(btnReject);

        add(new JScrollPane(table), BorderLayout.CENTER);
        add(buttonPanel, BorderLayout.SOUTH);

        btnApprove.addActionListener(e -> handleDecision(TOPIC_APPROVED, null));
        btnReject.addActionListener(e -> {
            String reason = JOptionPane.showInputDialog(this, "Unesite razlog odbijanja fakture: ", "Obavezan unos", JOptionPane.WARNING_MESSAGE);
            if(reason == null || reason.trim().isEmpty()) {
                JOptionPane.showMessageDialog(this, "Morate unijeti razlog da biste odbili fakturu", "Greska", JOptionPane.ERROR_MESSAGE);
                return;
            }
            handleDecision(TOPIC_REJECTED, reason);
        });

        new Thread(this::initMQSystem).start();
    }

    private void initMQSystem() {
        try {
            com.rabbitmq.client.ConnectionFactory factory = new com.rabbitmq.client.ConnectionFactory();
            factory.setHost("localhost");
            com.rabbitmq.client.Connection connection = factory.newConnection();
            channel = connection.createChannel();
            publishChannel = connection.createChannel();
            publishChannel.confirmSelect();
            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);

            channel.queueDeclare(QUEUE_CORE, true, false, false, null);
            channel.queueBind(QUEUE_CORE, EXCHANGE_NAME, TOPIC_ENRICHED);
            channel.queueDeclare(QUEUE_GUI, true, false, false, null);
            channel.queueBind(QUEUE_GUI, EXCHANGE_NAME, TOPIC_PENDING);

            DeliverCallback coreCallback = (consumerTag, delivery) -> {
                try {
                String message = new String(delivery.getBody(), "UTF-8");
                Map<String, Object> invoiceData = objectMapper.readValue(message, Map.class);
                double totalBam = Double.parseDouble(invoiceData.get("totalBAM").toString());

                if (totalBam <= 100.0) {
                    System.out.println("[Approval] Iznos " + totalBam + " BAM <= 100. Automatsko odobrenje.");
                    publish(TOPIC_APPROVED, message);
                } else {
                    System.out.println("[Approval] Iznos " + totalBam + " BAM > 100. Saljem na " + TOPIC_PENDING);
                    publish(TOPIC_PENDING, message);
                }
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                } catch (Exception e) {
                    channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                }
            };
            channel.basicConsume(QUEUE_CORE, false, coreCallback, consumerTag -> {});


            channel.queueDeclare(QUEUE_GUI, true, false, false, null);
            channel.queueBind(QUEUE_GUI, EXCHANGE_NAME, TOPIC_PENDING);

            DeliverCallback guiCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), "UTF-8");
                Map<String, Object> invoiceData = objectMapper.readValue(message, Map.class);

                String id = invoiceData.get("id").toString();
                String currency = invoiceData.get("currency").toString();
                double totalBam = Double.parseDouble(invoiceData.get("totalBAM").toString());

                Map<String, Object> client = (Map<String, Object>) invoiceData.get("client");
                String clientName = client != null ? client.get("name").toString() : "Nepoznato";

                SwingUtilities.invokeLater(() -> {
                    Long previousTag = pendingTags.put(id, delivery.getEnvelope().getDeliveryTag());
                    if (previousTag != null) {
                        try { channel.basicAck(previousTag, false); } catch (IOException e) { e.printStackTrace(); }
                        return;
                    }
                    tableModel.addRow(new Object[]{id, clientName, currency, totalBam, message});
                });
            };
            channel.basicConsume(QUEUE_GUI, false, guiCallback, consumerTag -> {});
            } catch (Exception e) {
            e.printStackTrace();
            }
        }
        private void handleDecision(String targetTopic, String rejectionReason) {
            int selectedRow = table.getSelectedRow();
            if (selectedRow == -1) {
                JOptionPane.showMessageDialog(this, "Molimo izaberite fakturu iz tabele!");
                return;
            }

            String originalJson = (String) tableModel.getValueAt(selectedRow, 4);
            String invoiceId = (String) tableModel.getValueAt(selectedRow, 0);

            try {
                String finalJson = originalJson;

                if (rejectionReason != null) {
                    ObjectNode node = (ObjectNode)  objectMapper.readTree(originalJson);
                    node.put("rejectionReason", rejectionReason);
                    finalJson = objectMapper.writeValueAsString(node);
                }

                publish(targetTopic, finalJson);
                Long tag = pendingTags.get(invoiceId);
                if (tag != null) channel.basicAck(tag, false);
                pendingTags.remove(invoiceId);
                System.out.println("[Approval GUI] Odluka donesena za " + invoiceId + " -> " + targetTopic);

                tableModel.removeRow(selectedRow);
            } catch (Exception e) {
                e.printStackTrace();
                JOptionPane.showMessageDialog(this, "Greska: " + e.getMessage());
            }
    }

    private static synchronized void publish(String topic, String json) throws Exception {
        ObjectNode node = (ObjectNode) objectMapper.readTree(json);
        node.put("status", TOPIC_APPROVED.equals(topic) ? "APPROVED" : TOPIC_REJECTED.equals(topic) ? "REJECTED" : "PENDING");
        publishChannel.basicPublish(EXCHANGE_NAME, topic, MessageProperties.PERSISTENT_TEXT_PLAIN,
                objectMapper.writeValueAsBytes(node));
        publishChannel.waitForConfirmsOrDie(10000);
    }

    public static void main(String[] args){
        SwingUtilities.invokeLater(() -> {
            new ApprovalService().setVisible(true);
        });
    }
}
