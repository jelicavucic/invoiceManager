package common;

import java.io.Serializable;

public class InvoiceItem implements  Serializable {

    private static final long serialVersionUID = 1L;
    private String description;
    private int quantity;
    private double unitPrice;

    public InvoiceItem(){}

    public InvoiceItem(String description, int quantity, double unitPrice){
        this.description = description;
        this.quantity = quantity;
        this.unitPrice = unitPrice;
    }

    public String getDescription(){
        return description;
    }

    public int getQuantity(){
        return quantity;
    }

    public double getUnitPrice(){
        return unitPrice;
    }
}
