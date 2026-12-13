package monitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.swing.*;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.net.*;
import java.util.Collections;

public class MonitorGui extends JFrame {

    private static final String MULTICAST_ADDRESS = "239.0.0.1";
    private static final int MULTICAST_PORT = 4446;

    private DefaultTableModel tableModel;
    private JTable table;
    private ObjectMapper objectMapper = new ObjectMapper();

    public MonitorGui() {
        setTitle("Monitor Klijent");
        setSize(750, 400);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);

        tableModel = new DefaultTableModel(new Object[]{"ID", "Klijent", "Ukupno [BAM]", "Status", "Vrijeme"}, 0);
        table = new JTable(tableModel);

        add(new JScrollPane(table), BorderLayout.CENTER);

        new Thread(this::startMulticastListener).start();
    }

    private void startMulticastListener() {
        try {
            InetAddress group = InetAddress.getByName(MULTICAST_ADDRESS);
            InetSocketAddress groupAddress = new InetSocketAddress(group, MULTICAST_PORT);

            MulticastSocket socket = new MulticastSocket(null);
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress(MULTICAST_PORT));
            socket.setReceiveBufferSize(1024 * 1024);

            NetworkInterface netIf = common.MulticastConfig.networkInterface();

            socket.joinGroup(groupAddress, netIf);
            System.out.println("[Monitor] Pridruzen UDP grupi " + MULTICAST_ADDRESS + ":" + MULTICAST_PORT);

            byte[] buffer = new byte[2048];
            while (true) {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);

                String message = new String(packet.getData(), 0, packet.getLength(), java.nio.charset.StandardCharsets.UTF_8);
                System.out.println("[Monitor] Primio UDP: " + message);

                try {
                    JsonNode root = objectMapper.readTree(message);
                    String invoiceId = root.get("invoiceId").asText();
                    String clientName = root.get("clientName").asText();
                    double totalBAM = root.get("totalBAM").asDouble();
                    String status = root.get("status").asText();
                    String timestamp = root.get("timestamp").asText();

                    SwingUtilities.invokeLater(() -> {
                        tableModel.addRow(new Object[]{invoiceId, clientName, totalBAM, status, timestamp});
                    });
                } catch (Exception e) {
                    System.err.println("Greska prilikom parsiranjda UDP paketa: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> {
            new MonitorGui().setVisible(true);
        });
    }
}
