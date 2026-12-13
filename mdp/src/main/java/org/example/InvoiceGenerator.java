package org.example;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDate;
import java.util.Random;
import java.util.UUID;

public class InvoiceGenerator {

    private static final String TARGET_FOLDER = "invoices/inbox";

    private static final int TOTAL_INVOICES = 120;

    private static final int DELAY_MS = 100;

    private static final String[] CURRENCIES = {"BAM", "EUR", "USD", "CHF", "GBP"};

    private static final String[] CLIENT_NAMES = {
            "Tehnologix d.o.o.", "Balkan Trade", "Eco d.o.o.", "Express Dostava",
            "ETF Banja Luka", "Nova Gradnja a.d.", "Digital Solutions", "Agro Impex"
    };

    private static final String[] CLIENT_JIBS = {
            "4400123450001", "4400987650002", "4400555550003", "4400222220004",
            "1234567891012", "440011122", "44AA123450099", "4400777770007"
    };

    private static final String[] DESCRIPTIONS = {
            "Web development", "Hosting", "Konsultantske usluge", "Odrzavanje sistema",
            "Licenca softvera", "Dizajn usluge", "Transport", "Racunovodstvene usluge"
    };

    private static final Random random = new Random();

    public static void main(String[] args) {
        File folder = new File(TARGET_FOLDER);
        if (!folder.exists()) {
            folder.mkdirs();
        }

        System.out.println("[Generator] Pokrenut. Pravim " + TOTAL_INVOICES + " XML fajlova u folderu: " + folder.getAbsolutePath());

        for (int i = 0; i < TOTAL_INVOICES; i++) {
            try {
                String id = UUID.randomUUID().toString();
                String invoiceId = "INV-" + LocalDate.now().getYear() + "-" + id;

                String xmlContent = buildInvoiceXml(invoiceId);

                File file = new File(folder, "faktura_" + id + ".xml");
                try (FileWriter writer = new FileWriter(file)) {
                    writer.write(xmlContent);
                }

                System.out.println("[Generator] Kreiran fajl: " + file.getName());

                Thread.sleep(DELAY_MS);

            } catch (Exception e) {
                System.err.println("[Generator] Greska: " + e.getMessage());
            }
        }

        System.out.println("[Generator] Zavrseno. Ukupno kreirano: " + TOTAL_INVOICES + " faktura.");
    }

    private static String buildInvoiceXml(String invoiceId) throws IOException {
        int clientIndex = random.nextInt(CLIENT_NAMES.length);
        String clientName = CLIENT_NAMES[clientIndex];
        String jib = CLIENT_JIBS[clientIndex];
        String email = generateEmail(clientName);

        String currency = CURRENCIES[random.nextInt(CURRENCIES.length)];
        String date = generateDate();

        int itemCount = 1 + random.nextInt(3);
        StringBuilder itemsXml = new StringBuilder();
        for (int i = 0; i < itemCount; i++) {
            String description = DESCRIPTIONS[random.nextInt(DESCRIPTIONS.length)];
            int quantity = 1 + random.nextInt(20);
            double unitPrice = round2(5 + random.nextDouble() * 200);

            if (random.nextInt(20) == 0) {
                quantity = -quantity;
            }

            itemsXml.append("<item>")
                    .append("<description>").append(description).append("</description>")
                    .append("<quantity>").append(quantity).append("</quantity>")
                    .append("<unitPrice>").append(unitPrice).append("</unitPrice>")
                    .append("</item>");
        }

        return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<invoice>\n"
                + "<id>" + invoiceId + "</id>\n"
                + "<client>\n"
                + "<name>" + clientName + "</name>\n"
                + "<jib>" + jib + "</jib>\n"
                + "<email>" + email + "</email>\n"
                + "</client>\n"
                + "<date>" + date + "</date>\n"
                + "<currency>" + currency + "</currency>\n"
                + "<items>\n" + itemsXml + "\n</items>\n"
                + "</invoice>";
    }

    private static String generateEmail(String clientName) {
        String base = clientName.toLowerCase()
                .replaceAll("[^a-z0-9]", "")
                .replaceAll("doo", "");
        if (random.nextInt(20) == 0) {
            return base + "AT" + "example.com";
        }
        return "fakture@" + base + ".com";
    }

    private static String generateDate() {
        int scenario = random.nextInt(10);
        LocalDate date;

        if (scenario == 0) {
            date = LocalDate.now().plusDays(5 + random.nextInt(30));
        } else if (scenario == 1) {
            date = LocalDate.now().minusDays(400 + random.nextInt(100));
        } else {
            date = LocalDate.now().minusDays(random.nextInt(360));
        }
        return date.toString();
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
