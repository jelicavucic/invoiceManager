package watcher;

import java.io.*;
import java.net.Socket;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class WatcherService {

    private static final String HOST = "localhost";
    private static final int PORT = 8080;
    private static final String INBOX_DIR = "invoices/inbox";
    private static final String PROCESSED_DIR = "invoices/processed";

    private static final ExecutorService threadPool = Executors.newFixedThreadPool(10);

    public static void main(String[] args){
        try{
            Files.createDirectories(Paths.get(INBOX_DIR));
            Files.createDirectories(Paths.get(PROCESSED_DIR));

            WatchService watchService = FileSystems.getDefault().newWatchService();
            Path path = Paths.get(INBOX_DIR);

            path.register(watchService, StandardWatchEventKinds.ENTRY_CREATE);
            try (var files = Files.list(path)) {
                files.filter(p -> p.toString().endsWith(".xml")).forEach(p -> threadPool.execute(() -> processAndSendFile(p.toFile())));
            }

            System.out.println("[Watcher] Servis je uspjesno pokrenut. Pratim folder: " + INBOX_DIR);

            while(true){
                WatchKey key = watchService.take();

                for(WatchEvent<?> event : key.pollEvents()) {
                    WatchEvent.Kind<?> kind = event.kind();

                    if(kind == StandardWatchEventKinds.ENTRY_CREATE){
                        Path fileName = (Path) event.context();
                        File file = path.resolve(fileName).toFile();

                        if(file.getName().endsWith(".xml")){
                            System.out.println("[Watcher] Detektovan novi XML fajl: " + file.getName());

                            threadPool.execute(() -> processAndSendFile(file));
                        }
                    }
                }

                if(!key.reset()){
                    break;
                }
            }
        } catch(Exception e){
            System.out.println("[Watcher] Kriticna greska u radu servisa: " + e.getMessage());
        } finally {
            threadPool.shutdown();
        }
    }

    private static void processAndSendFile(File file){

        try{
            Thread.sleep(500);
        } catch (InterruptedException e){
            Thread.currentThread().interrupt();
            return;
        }

        String nitName = Thread.currentThread().getName();
        System.out.println("[Watcher][" + nitName + "] Zapoceta obrada i slanje za fajl: " + file.getName());

        try(Socket socket = new Socket(HOST, PORT)){
            socket.setSoTimeout(60000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            byte[] xmlBytes = Files.readAllBytes(file.toPath());

            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(xmlBytes);

            out.writeInt(xmlBytes.length);
            out.write(xmlBytes);
            out.write(hashBytes);
            out.flush();

            System.out.println("[Watcher][" + nitName + "] Podaci uspjesno poslati preko socketa za: " + file.getName());

            String ackResponse = in.readLine();
            System.out.println("[Watcher][" + nitName + "] Odgovor od parsera za " + file.getName() + ":" + ackResponse);

            if("ACK_RECEIVED".equals(ackResponse)){
                Path targetPath = Paths.get(PROCESSED_DIR, file.getName());
                Files.move(file.toPath(), targetPath, StandardCopyOption.REPLACE_EXISTING);
                System.out.println("[Watcher][" + nitName + "] USPJEH: Fajl " + file.getName() + "premjesten u /processed/");
            } else {
                System.err.println("[Watcher][" + nitName + "] Greska: Parser nije vratio ispravan ACK odgovor");
            }
        } catch(Exception e){
            System.out.println("[Watcher][" + nitName + "] Greska pri slanju fajla " + file.getName() + ": " + e.getMessage());
        }
    }
}
