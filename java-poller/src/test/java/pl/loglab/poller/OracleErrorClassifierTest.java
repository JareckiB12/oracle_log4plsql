package pl.loglab.poller;

import org.junit.jupiter.api.Test;
import pl.loglab.poller.oracle.OracleErrorClassifier;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OracleErrorClassifierTest {

    @Test
    void classifiesAuthErrorsToPreventAccountLockout() {
        SQLException badPass = new SQLException("ORA-01017: invalid credential or not authorized", "72000", 1017);
        assertEquals(OracleErrorClassifier.Category.AUTH, OracleErrorClassifier.classify(badPass));

        RuntimeException wrapped = new RuntimeException("Wrapper", new SQLException("ORA-28000: The account is locked"));
        assertEquals(OracleErrorClassifier.Category.AUTH, OracleErrorClassifier.classify(wrapped));
    }

    @Test
    void classifiesSchemaErrors() {
        SQLException noTable = new SQLException("ORA-00942: table or view does not exist", "42000", 942);
        assertEquals(OracleErrorClassifier.Category.SCHEMA, OracleErrorClassifier.classify(noTable));
    }

    @Test
    void classifiesTransientErrorsAndPdbClosed() {
        SQLException pdbClosed = new SQLException("ORA-01109: database not open", "99999", 1109);
        assertEquals(OracleErrorClassifier.Category.TRANSIENT, OracleErrorClassifier.classify(pdbClosed));

        SQLRecoverableException netDrop = new SQLRecoverableException("IO Error: The Network Adapter could not establish the connection");
        assertEquals(OracleErrorClassifier.Category.TRANSIENT, OracleErrorClassifier.classify(netDrop));
    }
}
