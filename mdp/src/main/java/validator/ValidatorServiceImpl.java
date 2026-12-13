package validator;

import common.*;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class ValidatorServiceImpl extends UnicastRemoteObject implements ValidationService{

    private static final List<String> ALLOWED_CURRENCIES = Arrays.asList("BAM", "EUR", "USD", "CHF", "GBP");

    protected ValidatorServiceImpl() throws RemoteException{
        super();
    }

    @Override
    public ValidationResult validate(Invoice invoice) throws RemoteException {
        List<String> errors = new ArrayList<>();
        if (invoice == null) {
            return new ValidationResult(false, List.of("Faktura nije dostavljena."), LocalDateTime.now().toString());
        }
        if (invoice.getId() == null || invoice.getId().isBlank()) errors.add("ID fakture je obavezan.");
        System.out.println("[Validator] Validacija fakture ID: " + invoice.getId());

        Client client = invoice.getClient();

        if(client == null || client.getJib() == null || !client.getJib().matches("\\d{13}")){
            errors.add("JIB mora imati tacno 13 cifara.");
        }

        if(client == null || client.getEmail() == null
                || !client.getEmail().matches("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$")){
            errors.add("Format email adrese nije validan.");
        }

        try{
            LocalDate invoiceDate = LocalDate.parse(invoice.getDate(), DateTimeFormatter.ISO_LOCAL_DATE);
            if(invoiceDate.isAfter((LocalDate.now())) || invoiceDate.isBefore(LocalDate.now().minusDays(365))){
                errors.add("Datum je u buducnosti ili je stariji od 365 dana.");
            }
        } catch(Exception e){
            errors.add("Format datuma mora biti YYYY-MM-DD.");
        }

        if(invoice.getCurrency() == null || !ALLOWED_CURRENCIES.contains(invoice.getCurrency())) {
            errors.add("Valuta nije podrzana.");
        }

        List<InvoiceItem> items = invoice.getItems();
        if(items == null || items.isEmpty()){
            errors.add("Faktura mora imati stavke.");
        } else {
            double totalSum = 0;
            for(InvoiceItem item : items){
                if (item == null) { errors.add("Nevalidna stavka."); continue; }
                if(item.getQuantity() <= 0 || !Double.isFinite(item.getUnitPrice()) || item.getUnitPrice() <= 0) errors.add("Nevalidna stavka.");
                totalSum += item.getQuantity() * item.getUnitPrice();
            }
            if(!Double.isFinite(totalSum) || totalSum <= 0 || totalSum >= 1000000) errors.add("Ukupan iznos izvan dozvoljenog opsega.");
        }

        return new ValidationResult(errors.isEmpty(), errors, LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
    }

    public static void main(String[] args) {
        try {
            Registry registry = LocateRegistry.createRegistry(1099);
            registry.rebind("ValidationService", new ValidatorServiceImpl());
            System.out.println("[Validator] RMI Servis pokrenut.");
        } catch (Exception e) { e.printStackTrace(); }
    }
}
