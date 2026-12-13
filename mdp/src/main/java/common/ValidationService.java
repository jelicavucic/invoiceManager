package common;

import java.rmi.Remote;
import java.rmi.RemoteException;
public interface ValidationService extends Remote{

    ValidationResult validate(Invoice invoice) throws RemoteException;
}
