package common;

import java.io.Serializable;
import java.util.List;

public class ValidationResult implements Serializable{

    private static final long serialVersionUID = 1L;
    private boolean valid;
    private List<String> errors;
    private String validatorTimestamp;

    public ValidationResult(boolean valid, List<String> errors, String validatorTimestamp){
        this.valid = valid;
        this.errors = errors;
        this.validatorTimestamp = validatorTimestamp;
    }

    public boolean isValid() {
        return valid;
    }

    public List<String>  getErrors() {
        return errors;
    }

    public String getValidatorTimestamp() {
        return validatorTimestamp;
    }

    @Override
    public String toString(){
        return "ValidationResult{valid=" + valid + ", errors=" + errors + ", timestamp=" + validatorTimestamp + "}";
    }
}
